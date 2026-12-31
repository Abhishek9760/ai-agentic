# Production-Grade Agentic Codebase & Docs Debugger
### A Complete L4/SDE-2 FAANG-Level Engineering Blueprint & Deep Learning Curriculum

---

## 1. Project Philosophy & Why This Signals FAANG-Level Engineering

Most portfolio AI projects are thin wrappers around an LLM API (`PDF -> LangChain -> OpenAI -> Streamlit`). They fail FAANG-level scrutiny because they hide every hard engineering problem behind abstractions and provide zero measurable proof of quality.

This project is designed to demonstrate **systems-level AI engineering**:
1. **Zero-Magic Hybrid Retrieval:** Raw PostgreSQL (`pgvector` + `tsvector`) with Reciprocal Rank Fusion (RRF) and cross-encoder reranking—no black-box retrieval wrappers.
2. **Deterministic, Fault-Tolerant Agentic Control:** Explicit state machines in LangGraph with bounded execution, token budgets, citation verification, and crash recovery.
3. **Latency & Cost Engineering:** Sub-50ms semantic caching via Redis, Server-Sent Events (SSE) streaming, and structured telemetry (TTFT, p95 latency, USD/query).
4. **Empirical Evaluation:** A reproducible evaluation harness proving that every added layer of complexity actually improved *Context Recall*, *Faithfulness*, and *Latency*.

---

## 2. System Architecture

```mermaid
flowchart TD
    User["Client / CLI / UI"] -->|"POST /query (SSE)"| API["FastAPI Gateway"]
    API --> Cache{"Redis Semantic Cache\n(Cosine >= 0.92)"}

    Cache -->|"Cache Hit (<50ms)"| Stream["SSE Token Stream"]
    Cache -->|"Cache Miss"| Graph["LangGraph Agent Orchestrator"]

    Graph --> Router{"Query Router\n(Max 4 Steps / Token Budget)"}
    Router -->|"Direct Answer"| Synth["LLM Synthesizer"]
    Router -->|"Code / Docs Lookup"| Hybrid["Hybrid Retrieval Engine"]
    Router -->|"Exact Symbol Lookup"| Symbol["AST / Metadata SQL Tool"]

    Hybrid --> Dense["pgvector HNSW\n(Dense Search)"]
    Hybrid --> Sparse["Postgres tsvector\n(BM25 Lexical)"]

    Dense --> RRF["Reciprocal Rank Fusion (RRF)"]
    Sparse --> RRF
    RRF --> Rerank["Cross-Encoder Reranker"]
    Rerank --> Synth
    Symbol --> Synth

    Synth --> Verify{"Citation Verifier\n(Hallucination Check)"}
    Verify -->|"Invalid Citation & Steps < Max"| Router
    Verify -->|"Verified / Max Steps"| SaveCache["Async Write to Redis Cache"]
    SaveCache --> Stream
    Stream --> User

    Graph -.->|"State Checkpoints"| PG[("PostgreSQL\n(pgvector + Checkpointer)")]
    API -.->|"JSON Telemetry"| Logs["Structured Logs\n(TTFT / p95 / Cost)"]
```

### Core Tech Stack & Architectural Trade-Offs

| Component | Choice | Why (Interview Defense) |
| :--- | :--- | :--- |
| **API Layer** | FastAPI (`async`) | Native async I/O for concurrent DB/LLM calls, Pydantic validation, and clean SSE streaming. |
| **Vector + Lexical DB** | PostgreSQL (`pgvector` + `tsvector`) | Eliminates dual-write consistency bugs between a separate vector DB and relational DB; supports ACID transactions and metadata pre-filtering. |
| **Agent Orchestrator** | LangGraph | Models agents as explicit cyclic graphs with typed state, deterministic edges, and built-in PostgreSQL checkpointing for crash recovery. |
| **Semantic Cache** | Redis Stack | In-memory HNSW/flat vector lookup for sub-50ms cache hits on semantically equivalent queries. |
| **Embeddings / Reranker** | `BAAI/bge-small-en-v1.5` & `cross-encoder/ms-marco-MiniLM-L-6-v2` | Running lightweight local models via `sentence-transformers` or Ollama keeps ingestion/reranking costs at \$0 and exposes you to real inference latency trade-offs. |
| **Containerization** | Docker Compose | Reproducible local infrastructure (`postgres`, `redis`, `api`). |

---

## 3. Repository Structure

Organize the repository like a production backend service, not a collection of Jupyter notebooks:

```text
agentic-codebase-debugger/
├── docker-compose.yml
├── pyproject.toml
├── .env.example
├── db/
│   └── init.sql                  # pgvector, tsvector, HNSW & GIN indexes
├── src/
│   ├── main.py                   # FastAPI app, SSE /query, /search, /metrics
│   ├── config.py                 # Pydantic Settings (thresholds, budgets, models)
│   ├── ingestion/
│   │   ├── ast_chunker.py        # Python AST function/class extractor
│   │   ├── md_chunker.py         # Header-hierarchy Markdown chunker
│   │   └── pipeline.py           # Idempotent batch ingestion & embedding
│   ├── retrieval/
│   │   ├── hybrid_search.py      # Raw SQL RRF query (pgvector + tsvector)
│   │   └── reranker.py           # Cross-encoder reranking module
│   ├── agent/
│   │   ├── state.py              # TypedDict AgentState with budgets
│   │   ├── tools.py              # Bounded tools with timeout/error handling
│   │   ├── nodes.py              # Router, Synthesizer, Citation Verifier
│   │   └── graph.py              # LangGraph compilation + PostgresSaver
│   ├── cache/
│   │   └── semantic_cache.py     # Redis Stack vector index & commit-hash TTL
│   └── telemetry/
│       └── logger.py             # Structured JSON logs (TTFT, tokens, USD cost)
├── eval/
│   ├── dataset.json              # 50 golden & adversarial queries
│   ├── metrics.py                # Context Recall, Faithfulness, Refusal Rate
│   └── run_eval.py               # Automated A/B/C benchmark runner
└── loadtest/
    └── k6_script.js              # Concurrency & p95/p99 latency test
```

---

## 4. Infrastructure & Core SQL Setup (Day 1)

### `docker-compose.yml`

```yaml
services:
  postgres:
    image: pgvector/pgvector:pg16
    environment:
      POSTGRES_USER: rag_user
      POSTGRES_PASSWORD: rag_password
      POSTGRES_DB: rag_db
    ports:
      - "5432:5432"
    volumes:
      - pgdata:/var/lib/postgresql/data
      - ./db/init.sql:/docker-entrypoint-initdb.d/init.sql

  redis:
    image: redis/redis-stack:latest
    ports:
      - "6379:6379"
      - "8001:8001" # RedisInsight UI

volumes:
  pgdata:
```

### PostgreSQL Hybrid Search Schema (`db/init.sql`)

```sql
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE documents (
    id BIGSERIAL PRIMARY KEY,
    repo_name TEXT NOT NULL,
    file_path TEXT NOT NULL,
    symbol_name TEXT,                -- Function/Class name or Markdown heading
    start_line INT,                  -- Exact line citation for code chunks
    end_line INT,
    chunk_type TEXT NOT NULL,        -- 'code' | 'markdown'
    content TEXT NOT NULL,
    commit_hash TEXT NOT NULL,
    embedding VECTOR(384),           -- Match your embedding model dimension
    fts TSVECTOR GENERATED ALWAYS AS (
        setweight(to_tsvector('english', coalesce(symbol_name, '')), 'A') ||
        setweight(to_tsvector('english', content), 'B')
    ) STORED,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (repo_name, file_path, symbol_name, start_line, commit_hash)
);

-- HNSW index for fast approximate nearest neighbor search
CREATE INDEX idx_documents_embedding ON documents
USING hnsw (embedding vector_cosine_ops)
WITH (m = 16, ef_construction = 64);

-- GIN index for fast lexical (BM25-style) search
CREATE INDEX idx_documents_fts ON documents USING GIN (fts);

-- B-tree index for deterministic metadata filtering
CREATE INDEX idx_documents_file_path ON documents (file_path);
```

### Reciprocal Rank Fusion (RRF) SQL Query

Use this single-roundtrip SQL query in `src/retrieval/hybrid_search.py` to fuse dense and sparse rankings without pulling thousands of rows into Python:

```sql
WITH vector_search AS (
    SELECT
        id,
        ROW_NUMBER() OVER (ORDER BY embedding <=> $1::vector) AS rank
    FROM documents
    WHERE repo_name = $3
    ORDER BY embedding <=> $1::vector
    LIMIT 50
),
lexical_search AS (
    SELECT
        id,
        ROW_NUMBER() OVER (ORDER BY ts_rank_cd(fts, plainto_tsquery('english', $2)) DESC) AS rank
    FROM documents
    WHERE repo_name = $3
      AND fts @@ plainto_tsquery('english', $2)
    ORDER BY ts_rank_cd(fts, plainto_tsquery('english', $2)) DESC
    LIMIT 50
)
SELECT
    d.id,
    d.file_path,
    d.symbol_name,
    d.start_line,
    d.end_line,
    d.content,
    COALESCE(1.0 / (60 + v.rank), 0.0) + COALESCE(1.0 / (60 + l.rank), 0.0) AS rrf_score
FROM documents d
LEFT JOIN vector_search v ON d.id = v.id
LEFT JOIN lexical_search l ON d.id = l.id
WHERE v.id IS NOT NULL OR l.id IS NOT NULL
ORDER BY rrf_score DESC
LIMIT 20;
```

---

## 5. The 4-Week Build-and-Learn Sprint

### Week 1: Structure-Aware Ingestion & Hybrid Retrieval Engine
**Goal:** Build a rock-solid retrieval pipeline with zero LangChain abstractions.

#### Implementation Checklist
1. **Target Corpus:** Clone a real open-source repository (~200–500 files, e.g., `fastapi/fastapi` or `pydantic/pydantic`).
2. **Structure-Aware Chunker:**
   * **Python (`.py`):** Use Python's built-in `ast` module to walk `ast.FunctionDef`, `ast.AsyncFunctionDef`, and `ast.ClassDef`. Record `file_path`, `symbol_name`, `node.lineno`, and `node.end_lineno`. Never split a function in half.
   * **Markdown (`.md`):** Split by `#`, `##`, `###` headers, prepending the parent heading breadcrumb (e.g., `Docs > Middleware > CORS`) to every chunk so it never loses context.
3. **Reciprocal Rank Fusion (RRF):**
   Combine top-50 vector results and top-50 lexical results using:
   $$\text{RRF}(d) = \frac{1}{k + \text{rank}_{\text{vector}}(d)} + \frac{1}{k + \text{rank}_{\text{fts}}(d)} \quad (k = 60)$$
4. **Cross-Encoder Reranker:** Pass the top-20 RRF candidates through `cross-encoder/ms-marco-MiniLM-L-6-v2` and return the top-5 chunks.
5. **Deliverable:** A FastAPI `POST /search` endpoint returning ranked chunks with `file_path`, `symbol_name`, `rrf_score`, and `rerank_score`.

---

### Week 2: Stateful Agentic Orchestration & Guardrails
**Goal:** Build a fault-tolerant LangGraph agent that reasons over retrieved context, refuses to hallucinate, and respects hard budgets.

#### Implementation Checklist
1. **Typed Agent State (`src/agent/state.py`):**
   ```python
   from typing import Annotated, TypedDict
   from langgraph.graph.message import add_messages

   class AgentState(TypedDict):
       query: str
       messages: Annotated[list, add_messages]
       retrieved_chunks: list[dict]
       step_count: int
       max_steps: int          # Hard cap = 4
       token_usage: int
       max_tokens: int         # Hard budget cap (e.g., 8000)
       citations_valid: bool
       final_answer: str
   ```
2. **Graph Nodes (`src/agent/nodes.py`):**
   * `router_node`: Decides whether to call `hybrid_search`, `lookup_symbol` (exact SQL lookup by `symbol_name` or `file_path`), or answer directly.
   * `tool_node`: Executes tools with explicit `asyncio.wait_for` timeouts and structured error serialization (never crash the graph on a tool error; feed the error back to the state).
   * `synthesizer_node`: Generates an answer with strict inline citations (`[file_path:symbol_name:L10-L42]`).
   * `verifier_node`: Deterministic regex check verifying that every cited `file_path` and `symbol_name` actually appeared in `retrieved_chunks`. If invalid and `step_count < max_steps`, route back to re-retrieve or regenerate.
3. **Crash Recovery:** Wire `langgraph-checkpoint-postgres` (`AsyncPostgresSaver`) so every node transition is persisted by `thread_id`.
4. **Deliverable:** A `/query` endpoint backed by the LangGraph state machine that gracefully degrades when hitting `max_steps` or `max_tokens`.

---

### Week 3: Semantic Caching, Streaming & Observability
**Goal:** Make the system feel instant and measurable like a production service.

#### Implementation Checklist
1. **Redis Semantic Cache (`src/cache/semantic_cache.py`):**
   * Create a Redis vector index (`FT.CREATE idx:semantic_cache ON HASH PREFIX 1 cache: SCHEMA embedding VECTOR FLAT 6 TYPE FLOAT32 DIM 384 DISTANCE_METRIC COSINE commit_hash TAG`).
   * On incoming query: embed the query, run KNN search filtered by `@commit_hash:{<current_sha>}`.
   * If `1 - vector_distance >= 0.92` (cosine similarity threshold), immediately stream the cached response and log `cache_hit=True`.
   * On cache miss: run LangGraph, stream the response, and asynchronously write `(query_embedding, final_answer, citations, commit_hash)` to Redis with a 24h TTL.
2. **SSE Streaming:** Use FastAPI `StreamingResponse(..., media_type="text/event-stream")` to stream tokens as they are generated, tracking **TTFT (Time to First Token)**.
3. **Structured Telemetry:** Log a JSON record per request containing:
   `request_id`, `cache_hit`, `ttft_ms`, `total_latency_ms`, `steps_taken`, `prompt_tokens`, `completion_tokens`, `estimated_cost_usd`.
4. **Deliverable:** Live SSE streaming endpoint + a `/metrics/summary` endpoint showing p50/p95 latency, cache hit rate, and total spend.

---

### Week 4: Automated Eval Harness & Load Testing
**Goal:** Prove your engineering decisions with hard numbers.

#### Implementation Checklist
1. **Golden Evaluation Dataset (`eval/dataset.json`):**
   * **35 realistic multi-hop engineering questions** about your target repo (with ground-truth `expected_files` and `reference_answer`).
   * **15 adversarial / unanswerable questions** (e.g., asking about features that don't exist in the repo) to test **hallucination refusal rate**.
2. **Automated Eval Script (`eval/run_eval.py`):**
   Run the exact same 50 questions across **3 configurations**:
   * **Baseline A:** Naive Vector Search (fixed 500-char chunks, no reranker, no cache).
   * **Config B:** Structure-Aware Chunking + Hybrid RRF + Cross-Encoder Reranker.
   * **Config C:** Full Agentic LangGraph + Citation Verifier + Redis Semantic Cache.
3. **Load Testing (`loadtest/k6_script.js`):**
   Simulate 20 concurrent users hitting `/query` with a realistic 30% repeat/paraphrased query distribution to measure real-world p95 latency and cache hit impact.
4. **Publish Benchmarks in `README.md`:**

   | Configuration | Context Recall | Faithfulness | Refusal Accuracy | p95 Latency | Avg Cost / Query |
   | :--- | :---: | :---: | :---: | :---: | :---: |
   | Baseline (Naive Vector) | 0.61 | 0.72 | 0.40 | 2.9s | $0.0042 |
   | Hybrid RRF + Reranker | 0.88 | 0.89 | 0.73 | 2.1s | $0.0038 |
   | Full Agent + Verifier + Cache | 0.91 | 0.95 | 0.93 | 1.8s (38ms hit) | $0.0024 |

   *(Replace these placeholders with your actual measured numbers.)*

---

## 6. Exhaustive Learning Resources (Curated by Topic)

Do not read everything before coding. Use this as a **Just-In-Time reference library**—read the specific resource for the week you are currently building.

### A. Core Books (Systems & AI Engineering)
1. ***AI Engineering* by Chip Huyen (O'Reilly, 2025)**
   * *What to read:* Chapter 3 (Evaluation Methodology), Chapter 4 (Evaluate AI Systems / AI-as-a-Judge), Chapter 6 (RAG and Agents), Chapter 10 (AI Engineering Architecture & User Feedback).
   * *Why:* The single best modern book on moving from toy LLM demos to production systems.
2. ***Designing Data-Intensive Applications (DDIA)* by Martin Kleppmann**
   * *What to read:* Chapter 1 (Reliability, Scalability, Maintainability — percentiles like p95/p99), Chapter 3 (Storage and Retrieval — how B-Trees and inverted indexes work).
   * *Why:* Gives you the vocabulary and mental models FAANG interviewers expect when discussing databases and latency.

### B. Retrieval, Vector Search & Hybrid Ranking (Week 1)
1. **PostgreSQL `pgvector` Official README** (`github.com/pgvector/pgvector`)
   * *Focus on:* HNSW index parameters (`m`, `ef_construction`, `hnsw.ef_search`), iterative index scans, and filtering trade-offs.
2. **PostgreSQL Official Docs — Full Text Search** (`postgresql.org/docs/current/textsearch.html`)
   * *Focus on:* `tsvector`, `tsquery`, `setweight`, `ts_rank_cd`, and GIN indexes.
3. **Paper: *Reciprocal Rank Fusion outperforms Condorcet and individual Rank Learning Methods*** (Cormack, Clarke, Buettcher — SIGIR 2009)
   * *Why:* A short, 2-page paper that explains the math and intuition behind $k=60$ in RRF.
4. **Eugene Yan — *Improving Recommendation Systems & Search in the Age of LLMs*** (`eugeneyan.com`)
   * *Focus on:* Bi-encoders vs. Cross-encoders, why reranking dramatically boosts precision, and hybrid search patterns.
5. **Python `ast` Module Official Docs** (`docs.python.org/3/library/ast.html`)
   * *Focus on:* `ast.parse`, `ast.walk`, `ast.FunctionDef`, `ast.ClassDef`, and `lineno` / `end_lineno`.

### C. Agentic Workflows & Fault Tolerance (Week 2)
1. **LangChain Academy — *Introduction to LangGraph (Python)*** (`academy.langchain.com` — Free)
   * *Focus on:* Modules 1–4 (State schemas, reducers, conditional edges, tool calling, memory/checkpointing). Skip third-party YouTube tutorials; learn directly from the maintainers.
2. **Anthropic Engineering Blog — *Building Effective Agents*** (`anthropic.com/research/building-effective-agents`)
   * *Why:* Essential reading on when to use deterministic workflows vs. autonomous agents, tool design, and preventing runaway loops.
3. **LangGraph Persistence Docs** (`langchain-ai.github.io/langgraph/concepts/persistence/`)
   * *Focus on:* `PostgresSaver`, `thread_id`, and resuming interrupted graph executions.

### D. Semantic Caching, Streaming & Observability (Week 3)
1. **Redis Official Docs — *Vector Search & Semantic Caching*** (`redis.io/docs/latest/develop/interact/search-and-query/advanced-concepts/vectors/`)
   * *Focus on:* `FT.CREATE` with `VECTOR FLAT` vs `VECTOR HNSW`, `COSINE` distance, and hybrid tag filtering (for commit-hash invalidation).
2. **FastAPI Docs — *StreamingResponse & BackgroundTasks*** (`fastapi.tiangolo.com/advanced/custom-response/`)
   * *Focus on:* Async generators (`yield f"data: {chunk}\n\n"`) for Server-Sent Events (SSE) and non-blocking cache writes.
3. **Eugene Yan — *Patterns for Building LLM-based Systems & Products*** (`eugeneyan.com/writing/llm-patterns/`)
   * *Focus on:* The sections on **Caching**, **Guardrails**, and **Latency Optimization (TTFT)**.

### E. Evaluation Harnesses & Load Testing (Week 4)
1. **Hamel Husain — *Your AI Product Needs Evals*** (`hamel.dev/blog/posts/evals/`)
   * *Why:* The industry-standard practical guide on building a domain-specific evaluation harness, error analysis, and calibrating LLM-as-a-judge.
2. **RAGAS Official Documentation — *Metrics*** (`docs.ragas.io`)
   * *Focus on:* Exact formulas and prompts for **Context Recall**, **Context Precision**, and **Faithfulness**.
3. **Grafana k6 Official Docs — *HTTP Requests & Thresholds*** (`grafana.com/docs/k6/latest/`)
   * *Focus on:* Writing a 30-line JS script with `stages` (ramp-up/sustain/ramp-down) and `thresholds` (`http_req_duration: ['p(95)<2000']`).

---

## 7. FAANG Interview Defense: Questions You Must Be Ready to Answer

When you put this on your resume, expect a Senior/Staff engineer to grill you on these exact questions:

1. **Why PostgreSQL (`pgvector`) instead of Pinecone/Qdrant?**
   * *Defense:* At <10M chunks, `pgvector` with HNSW provides sub-20ms search while keeping metadata, full-text `tsvector`, and agent checkpoints in a single ACID-compliant store—eliminating dual-write sync bugs and operational overhead. At 100M+ vectors, I would shard or offload to a dedicated vector store.
2. **How do you prevent your semantic cache from returning wrong or stale answers?**
   * *Defense:* Two mechanisms: (a) A strict cosine similarity threshold ($\ge 0.92$) tuned against false-positive rates on our eval set, and (b) Namespacing cache keys by repository `commit_hash` so code updates automatically invalidate stale answers.
3. **What happens if the LLM enters an infinite tool-calling loop?**
   * *Defense:* The LangGraph state enforces a hard `max_steps` counter and a `max_tokens` budget. Crossing either triggers a deterministic edge to a graceful-degradation node that summarizes partial evidence rather than hanging or burning API credits.
4. **Why not just stuff the whole repo into a 1M-token context window?**
   * *Defense:* Cost, latency (TTFT scales poorly with massive prefill), and the "lost-in-the-middle" attention degradation problem. Hybrid retrieval + reranking keeps prompts under 4k tokens, cutting latency and cost by >10x.

---

## 8. Resume Bullets Template (Once Completed)

Replace your junior projects with this entry:

> **Agentic Codebase & Documentation Debugger** | *Python, FastAPI, LangGraph, PostgreSQL (pgvector), Redis, Docker*
> * Engineered a hybrid retrieval engine combining AST-aware code chunking, PostgreSQL `pgvector` (HNSW) + `tsvector` Reciprocal Rank Fusion, and cross-encoder reranking, improving Context Recall from **X%** to **Y%** over naive vector search.
> * Architected a fault-tolerant LangGraph agent with PostgreSQL checkpointing, deterministic citation verification, and hard step/token budgets, achieving **Z%** faithfulness and **W%** hallucination refusal accuracy on a 50-query eval suite.
> * Implemented a Redis semantic cache with commit-hash invalidation and SSE streaming, reducing p95 cache-hit latency to **<40ms** and cutting LLM API costs by **~40%**.
