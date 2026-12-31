# Distributed Resumable File Transfer & Delta-Sync Engine

### A Complete L4/SDE-2 FAANG-Level Engineering Blueprint & Deep Learning Curriculum

## 1. Project Philosophy & Why This Signals FAANG-Level Engineering

Because you already work on **IBM Aspera**, building an open-source, high-throughput resumable file transfer and delta-sync engine is the ultimate domain-aligned portfolio project. It proves you don't just close UI/API tickets—you deeply understand **network protocols, streaming I/O, content-addressed storage, backpressure, and failure recovery**.

Most developers build file uploads using `multipart/form-data` that crash on 500MB files or restart from 0% when Wi-Fi drops. This project demonstrates **systems-level engineering**:

1. **Idempotent, Resumable Chunked Transfers:** Split multi-gigabyte files into content-addressed chunks (SHA-256) so interrupted transfers resume from the exact failed byte without re-uploading completed chunks.
2. **Bandwidth-Saving Delta Sync:** Implement **Rolling Checksums (Adler-32 / Rabin-Karp)** or **Content-Defined Chunking (CDC / FastCDC)** so modifying 1MB inside a 2GB file only transfers the changed blocks, not the entire file.
3. **Concurrency & Backpressure Control:** Bounded worker pools, adaptive concurrency, exponential backoff with jitter, and memory-bounded streaming (transferring a 5GB file using $<100\text{MB}$ of RAM).
4. **Fault Injection & Empirical Benchmarks:** Programmatically simulate 10% packet loss, throttled bandwidth, and mid-transfer server crashes, proving 100% data integrity (end-to-end SHA-256 verification) and publishing real throughput numbers (MB/s).

## 2. System Architecture

```mermaid
flowchart TD
    CLI["Sync Client / CLI\n(Chunker + Worker Pool)"] -->|"1. Init Session & Chunk Manifest"| API["Transfer API Server\n(FastAPI / asyncio)"]
    API -->|"2. Check Existing Chunks"| PG[("PostgreSQL\n(Sessions, Files, Chunk Hashes)")]
    API -->|"3. Return Missing Chunk List"| CLI

    CLI -->|"4. Concurrent PUT /chunks/{sha256}\n(Backpressure + Retries)"| API
    API -->|"5. Stream & Verify SHA-256"| S3[("MinIO / S3\n(Content-Addressed Object Store)")]
    API -->|"6. Mark Chunk Committed"| PG

    CLI -->|"7. POST /sessions/{id}/complete"| API
    API -->|"8. Verify Manifest & Finalize"| PG
    API -.->|"Chaos Proxy\n(Packet Loss / Latency)"| CLI
```

### Core Tech Stack & Architectural Trade-Offs

| Component | Choice | Why (Interview Defense) |
| :--- | :--- | :--- |
| **Client & Server** | Python (`asyncio` + `FastAPI` + `httpx`) or Node.js (`streams`) | Non-blocking I/O allows saturating network bandwidth with concurrent chunk uploads while keeping memory usage strictly bounded via async semaphores and streaming generators. |
| **Metadata Store** | PostgreSQL | ACID transactions guarantee that a file version is only marked `COMMITTED` once all constituent chunks are durably stored in object storage, preventing partial/corrupted reads. |
| **Blob Storage** | MinIO (S3-compatible) | Content-addressed storage (`chunks/<sha256>`) gives automatic **global deduplication** across files and versions, and decouples metadata from heavy binary I/O. |
| **Fault Injection** | `toxiproxy` (Shopify) | Industry-standard TCP proxy for programmatically injecting latency, bandwidth limits, and mid-stream connection resets during automated tests. |
| **Containerization** | Docker Compose | Reproducible local infrastructure (`postgres`, `minio`, `toxiproxy`, `server`). |

## 3. Repository Structure

```text
delta-sync-engine/
├── docker-compose.yml            # Postgres, MinIO, Toxiproxy, API Server
├── pyproject.toml
├── db/
│   └── init.sql                  # Upload sessions, file manifests, chunk registry
├── src/
│   ├── server/
│   │   ├── main.py               # FastAPI server (init, upload chunk, complete, download)
│   │   ├── storage.py            # Async streaming to MinIO/S3 with SHA-256 verification
│   │   └── repository.py         # Idempotent Postgres state transitions
│   ├── client/
│   │   ├── cli.py                # CLI entry point (sync, download, verify)
│   │   ├── chunker.py            # Fixed-size + Rolling Hash / FastCDC chunker
│   │   ├── uploader.py           # Bounded asyncio worker pool + backoff with jitter
│   │   └── state.py              # Local SQLite/JSON resume checkpointing
│   └── common/
│       └── hashing.py            # Streaming SHA-256 & Rolling Checksum utilities
└── benchmarks/
    ├── chaos_test.py             # Kills server / injects packet loss via Toxiproxy
    └── throughput_bench.py       # Measures MB/s, RAM usage, and delta-sync savings
```

## 4. Infrastructure & Core Schema Setup (Day 1)

### `docker-compose.yml`

```yaml
services:
  postgres:
    image: postgres:16-alpine
    environment:
      POSTGRES_USER: sync_user
      POSTGRES_PASSWORD: sync_password
      POSTGRES_DB: sync_db
    ports:
      - "5432:5432"
    volumes:
      - pgdata:/var/lib/postgresql/data
      - ./db/init.sql:/docker-entrypoint-initdb.d/init.sql

  minio:
    image: minio/minio:latest
    command: server /data --console-address ":9001"
    environment:
      MINIO_ROOT_USER: minioadmin
      MINIO_ROOT_PASSWORD: minioadmin
    ports:
      - "9000:9000"
      - "9001:9001" # MinIO Web Console
    volumes:
      - miniodata:/data

  toxiproxy:
    image: ghcr.io/shopify/toxiproxy:latest
    ports:
      - "8474:8474" # Toxiproxy HTTP control API
      - "8888:8888" # Proxied port -> API server

volumes:
  pgdata:
  miniodata:
```

### PostgreSQL Metadata & Content-Addressed Schema (`db/init.sql`)

```sql
-- Content-addressed chunk registry (deduplicated globally by SHA-256)
CREATE TABLE chunks (
    sha256 CHAR(64) PRIMARY KEY,
    size_bytes BIGINT NOT NULL,
    storage_key TEXT NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- Resumable upload sessions
CREATE TABLE upload_sessions (
    session_id UUID PRIMARY KEY,
    file_path TEXT NOT NULL,
    total_size BIGINT NOT NULL,
    file_sha256 CHAR(64) NOT NULL,
    status TEXT NOT NULL DEFAULT 'IN_PROGRESS', -- 'IN_PROGRESS' | 'COMPLETED' | 'ABORTED'
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

-- Ordered manifest mapping a file/session to its exact sequence of chunks
CREATE TABLE session_chunks (
    session_id UUID REFERENCES upload_sessions(session_id) ON DELETE CASCADE,
    chunk_index INT NOT NULL,
    chunk_sha256 CHAR(64) NOT NULL,
    size_bytes BIGINT NOT NULL,
    uploaded BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (session_id, chunk_index)
);

CREATE INDEX idx_session_chunks_sha ON session_chunks (chunk_sha256);
```

## 5. The 4-Week Build-and-Learn Sprint

### Week 1: Streaming Chunker & Idempotent Resumable Uploads

**Goal:** Upload a 2GB file in 4MB chunks using $<100\text{MB}$ of RAM, with the ability to kill the client at 60% and resume cleanly from 60%.

#### Implementation Checklist
1. **Session Handshake (`POST /sessions/init`):**
   * Client streams the file once to compute chunk SHA-256 hashes and total file SHA-256.
   * Client sends the chunk manifest to the server.
   * Server checks the `chunks` table and returns **only the list of `missing_chunks`** (instant deduplication + resume!).
2. **Idempotent Chunk Upload (`PUT /sessions/{id}/chunks/{sha256}`):**
   * Server streams the request body directly to MinIO while computing SHA-256 on the fly.
   * If the computed hash does not match the URL `{sha256}`, reject with `HTTP 400` and discard the corrupt upload.
   * Use `INSERT INTO chunks ... ON CONFLICT (sha256) DO NOTHING` so duplicate retries from the client are 100% safe and idempotent.
3. **Finalization (`POST /sessions/{id}/complete`):**
   * Verify in a single SQL transaction that zero chunks in `session_chunks` have `uploaded = FALSE`, then flip session status to `COMPLETED`.

### Week 2: Delta Sync via Content-Defined Chunking (CDC)

**Goal:** Solve the "byte-insertion problem" where inserting 1 byte at the beginning of a file shifts all fixed-size chunk boundaries.

#### Implementation Checklist
1. **Why Fixed-Size Chunking Fails Delta Sync:** If you insert 10 bytes at offset 0 of a 1GB file, every fixed 4MB chunk shifts by 10 bytes, changing every single SHA-256 hash and forcing a 100% re-upload.
2. **Implement Rolling Hash / FastCDC (`src/client/chunker.py`):**
   * Slide a window over the byte stream computing a fast rolling hash (e.g., Gear hash / Rabin fingerprint).
   * Declare a chunk boundary whenever the rolling hash matches a bitmask (e.g., `(hash & 0x3FFFFF) == 0` for an average 4MB chunk), bounded by `min_chunk = 1MB` and `max_chunk = 8MB`.
   * Now, inserting 10 bytes at the start of a 1GB file only changes **1 chunk**; the remaining ~250 chunks keep their exact boundaries and SHA-256 hashes, achieving >99% bandwidth savings.
3. **Deliverable:** A unit test that inserts 1KB at the beginning, middle, and end of a 500MB binary file and proves that `<2%` of bytes are re-uploaded on sync.

### Week 3: Concurrency, Backpressure & Fault Tolerance

**Goal:** Maximize throughput on fast networks without OOM-crashing or DDOSing your own server on unstable networks.

#### Implementation Checklist
1. **Bounded Worker Pool & Memory Backpressure:**
   * Use an `asyncio.Queue(maxsize=8)` between the disk reader and HTTP uploader workers. If the network is slow, the queue fills up and automatically pauses disk reads—capping RAM usage regardless of file size.
2. **Retry Logic with Exponential Backoff + Full Jitter:**
   * On `5xx` or network timeout, retry with delay:
     $$\text{sleep} = \text{random}\left(0, \min(\text{cap}, \text{base} \times 2^{\text{attempt}})\right)$$
   * Never retry `4xx` errors (except `429 Too Many Requests`, where you honor `Retry-After`).
3. **Adaptive Concurrency (Bonus FAANG Signal):**
   * Start with `concurrency = 4`. If chunk latencies are low and error rate is 0%, ramp up to `16` (Additive Increase). If timeouts or `503`s occur, immediately halve concurrency (Multiplicative Decrease — TCP AIMD style).

### Week 4: Chaos Testing & Throughput Benchmarks

**Goal:** Intentionally break the network and server mid-transfer, then publish hard benchmarks in your `README.md`.

#### Implementation Checklist
1. **Chaos Suite (`benchmarks/chaos_test.py`):**
   * Route traffic through **Toxiproxy** and inject:
     1. `latency` (200ms + 50ms jitter)
     2. `bandwidth` cap (10 MB/s)
     3. `reset_peer` (drop 5% of TCP connections mid-chunk)
   * Run `docker restart api-server` halfway through a 1GB upload.
   * Assert that the transfer completes with **0 manual intervention** and the downloaded file's SHA-256 matches the source file bit-for-bit.
2. **Publish Benchmarks in `README.md`:**

   | Scenario (1GB File) | Throughput (MB/s) | Peak Client RAM | Bytes Transferred | Recovery Time |
   | :--- | :--- | :--- | :--- | :--- |
   | Clean Upload (8 Workers) | 185 MB/s | 64 MB | 1,024 MB | N/A |
   | Delta Sync (1MB Inserted at Offset 0) | 190 MB/s | 64 MB | **4.2 MB (99.6% saved)** | N/A |
   | Mid-Transfer Server Crash + 5% Drops | 112 MB/s | 68 MB | 1,040 MB | **1.4s auto-resume** |

   *(Replace these placeholders with your actual measured numbers.)*

## 6. Exhaustive Learning Resources (Curated by Topic)

Use the **Just-In-Time Loop**: read the specific resource for the week you are building, implement it, break it, and measure it.

### A. Core Books & Distributed Systems Foundations
1. ***Designing Data-Intensive Applications (DDIA)*** **by Martin Kleppmann**
   * *What to read:* Chapter 8 (The Trouble with Distributed Systems — unreliable networks, timeouts, partial failures) and Chapter 11 (Stream Processing — backpressure).
2. **MIT 6.5840 (Distributed Systems)** (`pdos.csail.mit.edu/6.824/`)
   * *What to read/watch:* Lecture 1–2 (RPCs, Threads, Fault Tolerance) and the **Google File System (GFS)** paper (chunking large files, metadata server vs. chunk servers).

### B. Resumable Upload Protocols & Delta Sync Algorithms (Weeks 1 & 2)
1. **The `tus.io` Resumable Upload Protocol Specification** (`tus.io/protocols/resumable-upload`)
   * *Why:* Short, clean, production-grade HTTP spec showing how real systems design resumable upload handshakes, offsets, and checksums.
2. **Andrew Tridgell — *The rsync algorithm*** (`rsync.samba.org/tech_report/`)
   * *Focus on:* The first 10 pages explaining rolling checksums and how rsync computes diffs over slow links.
3. **Paper: *FastCDC: a Fast and Efficient Content-Defined Chunking Approach for Data Deduplication*** (Xia et al., USENIX ATC 2016)
   * *Why:* Explains why Gear-based rolling hashes are 10x faster than Rabin fingerprints while achieving the same deduplication ratio.

### C. Networking, Concurrency & Backpressure (Week 3)
1. **Beej’s Guide to Network Programming** (`beej.us/guide/bgnet/`)
   * *Focus on:* How TCP send/receive buffers work, partial reads/writes, and why `send()` returning doesn't mean the remote server received the bytes.
2. **Python `asyncio` Official Docs — *Queues & Semaphores*** (`docs.python.org/3/library/asyncio-queue.html`)
   * *Focus on:* Bounded `asyncio.Queue(maxsize=N)` for memory-safe producer-consumer backpressure.
3. **AWS Builders' Library — *Timeouts, retries, and backoff with jitter*** (`aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/`)
   * *Why:* Explains why naive exponential backoff causes synchronized retry storms and why Full Jitter fixes it.

### D. Chaos Engineering & Storage (Week 4)
1. **Shopify Toxiproxy Documentation** (`github.com/Shopify/toxiproxy`)
   * *Focus on:* Adding `latency`, `bandwidth`, and `reset_peer` toxics via its HTTP API inside Python tests.
2. **MinIO / S3 Multipart Upload Docs** (`min.io/docs/minio/linux/developers/python/minio-py.html`)
   * *Focus on:* Streaming object uploads (`put_object` with known length) without buffering entire files in memory.

## 7. FAANG Interview Defense: Questions You Must Be Ready to Answer

1. **Why use Content-Defined Chunking (CDC) instead of fixed-size 4MB chunks?**
   * *Defense:* Fixed-size chunking suffers from the boundary-shift problem—inserting even 1 byte at the start of a file invalidates every subsequent chunk hash. CDC uses a rolling hash to anchor chunk boundaries to the *content* itself, so local edits only invalidate 1–2 chunks.
2. **Why store chunks in MinIO/S3 instead of PostgreSQL `BYTEA`?**
   * *Defense:* Databases are optimized for transactional metadata and B-Tree indexing, not multi-gigabyte binary blobs. Storing blobs in Postgres bloats WAL logs, ruins buffer-pool cache hit rates, and makes backups slow. Keeping metadata in Postgres and content-addressed blobs in S3/MinIO lets each layer scale independently.
3. **How do you garbage-collect orphaned chunks from aborted uploads?**
   * *Defense:* Run an asynchronous mark-and-sweep garbage collector (e.g., daily cron/worker) that finds chunks in `chunks` not referenced by any `COMPLETED` session and older than a 24-hour grace period (to avoid deleting chunks from active in-progress uploads), then deletes them from MinIO and Postgres.
4. **How would you scale this to 10Gbps+ over high-latency WAN links (like IBM Aspera)?**
   * *Defense:* Standard TCP suffers from head-of-line blocking and overly conservative congestion control (CUBIC) on high-BDP (Bandwidth-Delay Product) links with packet loss. At that scale, I would move the transport layer from TCP to **QUIC (UDP-based)** or a custom UDP protocol with **BBR congestion control** and **Selective Acknowledgments (SACK)** / Forward Error Correction (FEC).

## 8. Resume Bullets Template (Once Completed)

> **Distributed Resumable File Transfer & Delta-Sync Engine** | *Python (asyncio, FastAPI), PostgreSQL, MinIO (S3), Docker, Toxiproxy*
>
> * Engineered a content-addressed, resumable file transfer engine supporting concurrent chunk uploads with bounded `asyncio` backpressure, transferring **1GB+ files** at **X MB/s** while capping client memory under **70MB**.
> * Implemented **Content-Defined Chunking (FastCDC)** with rolling hashes and global SHA-256 deduplication, reducing bandwidth usage by **>99%** on incremental file modifications.
> * Built an automated chaos-testing suite using **Toxiproxy** to simulate 5% packet drops and mid-transfer server crashes, verifying **100% end-to-end SHA-256 integrity** and sub-2-second automatic resume.
