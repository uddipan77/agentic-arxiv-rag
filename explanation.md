# Production Agentic RAG System — Complete Project Explanation

## Table of Contents

1. [What is This Project?](#1-what-is-this-project)
2. [Tech Stack](#2-tech-stack)
3. [Architecture Overview](#3-architecture-overview)
4. [Docker Services (compose.yml)](#4-docker-services)
5. [Flow of Execution](#5-flow-of-execution)
6. [The Data Ingestion Pipeline (Airflow)](#6-the-data-ingestion-pipeline)
7. [How Search Works (OpenSearch)](#7-how-search-works)
8. [How the RAG Pipeline Works](#8-how-the-rag-pipeline-works)
9. [The Agentic RAG Workflow (LangGraph)](#9-the-agentic-rag-workflow)
10. [API Endpoints (FastAPI Routers)](#10-api-endpoints)
11. [User Interfaces](#11-user-interfaces)
12. [Observability & Caching](#12-observability-and-caching)
13. [File-by-File Breakdown](#13-file-by-file-breakdown)
14. [How Everything Connects (End-to-End)](#14-how-everything-connects)
15. [How the Notebooks Relate to src/ (The Build Journey)](#15-how-the-notebooks-relate-to-src-the-build-journey)

---

## 1. What is This Project?

This is a **production-grade Retrieval-Augmented Generation (RAG)** system built as a progressive 7-week course. It ingests academic papers from **arXiv**, parses their PDFs, stores their content, and lets users ask natural-language questions about them. An LLM (via Ollama) answers the questions using the retrieved paper content as context.

The system evolves from a simple keyword search to a full **Agentic RAG** — where an AI agent autonomously decides whether to search, grades retrieved documents for relevance, rewrites bad queries, and generates cited answers.

**In simple terms:** You feed it research papers → it understands them → you ask questions → it finds the right papers and gives you an answer with citations.

---

## 2. Tech Stack

| Technology | Role | Where Used |
|---|---|---|
| **Python 3.12** | Core language | Everything |
| **FastAPI** | Web framework / REST API | `src/main.py`, `src/routers/` |
| **PostgreSQL 16** | Relational database for paper metadata | `src/db/`, `src/models/` |
| **SQLAlchemy** | ORM (Object-Relational Mapping) | `src/db/`, `src/models/`, `src/repositories/` |
| **OpenSearch 2.19** | Search engine (BM25 + vector search) | `src/services/opensearch/` |
| **Ollama** | Local LLM serving (e.g. Llama 3.2) | `src/services/ollama/` |
| **Jina AI Embeddings v3** | Text → vector embeddings (1024-dim) | `src/services/embeddings/` |
| **LangGraph** | Agentic workflow orchestration | `src/services/agents/` |
| **LangChain** | LLM tooling and abstractions | `src/services/agents/tools.py` |
| **Apache Airflow** | Scheduled data ingestion pipeline | `airflow/` |
| **Redis** | Query response caching | `src/services/cache/` |
| **Langfuse** | LLM observability & tracing | `src/services/langfuse/` |
| **Gradio** | Web UI for asking questions | `src/gradio_app.py` |
| **Telegram Bot API** | Chat interface via Telegram | `src/services/telegram/` |
| **Docling** | PDF parsing (sections, tables, OCR) | `src/services/pdf_parser/` |
| **Docker / Docker Compose** | Container orchestration | `Dockerfile`, `compose.yml` |
| **Pydantic v2** | Data validation and settings | `src/schemas/`, `src/config.py` |
| **UV** | Fast Python package manager | `Dockerfile`, `pyproject.toml` |
| **Pytest** | Testing framework | `tests/` |
| **Ruff** | Linting and formatting | `pyproject.toml` |

---

## 3. Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                        USER INTERFACES                          │
│   Gradio Web UI (7861)  │  REST API (8000)  │  Telegram Bot     │
└────────────┬────────────┴────────┬──────────┴────────┬──────────┘
             │                     │                   │
             ▼                     ▼                   ▼
┌─────────────────────────────────────────────────────────────────┐
│                     FastAPI APPLICATION                          │
│  Routers: /ping  /ask  /stream  /hybrid-search  /ask-agentic   │
│  Dependencies: Dependency Injection via app.state               │
└──────┬──────────┬──────────┬──────────┬──────────┬──────────────┘
       │          │          │          │          │
       ▼          ▼          ▼          ▼          ▼
┌──────────┐ ┌────────┐ ┌────────┐ ┌────────┐ ┌────────────────┐
│ OpenSearch│ │ Ollama │ │  Jina  │ │ Redis  │ │  LangGraph     │
│ (Search) │ │ (LLM)  │ │(Embed) │ │(Cache) │ │  (Agentic RAG) │
└──────────┘ └────────┘ └────────┘ └────────┘ └────────────────┘
       │                                              │
       ▼                                              ▼
┌──────────┐                                   ┌──────────────┐
│PostgreSQL│                                   │   Langfuse   │
│(Metadata)│                                   │  (Tracing)   │
└──────────┘                                   └──────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                   AIRFLOW PIPELINE (Scheduled)                   │
│  Fetch arXiv Papers → Parse PDFs → Store in DB → Index in OS   │
└─────────────────────────────────────────────────────────────────┘
```

---

## 4. Docker Services

All services are defined in `compose.yml` and run on a shared Docker network called `rag-network`.

| Service | Port | Purpose |
|---|---|---|
| **rag-api** | 8000 | FastAPI application (the main app) |
| **postgres** | 5432 | PostgreSQL database for paper metadata |
| **opensearch** | 9200 | Search engine for BM25 + vector search |
| **opensearch-dashboards** | 5601 | OpenSearch visualization UI |
| **redis** | 6379 | Response caching layer |
| **ollama** | 11434 | Local LLM model serving |
| **airflow** | 8080 | Workflow scheduler for paper ingestion |
| **langfuse-web** | 3000 | LLM observability dashboard |
| **langfuse-worker** | — | Background processing for Langfuse |
| **langfuse-postgres** | — | Langfuse's own PostgreSQL instance |
| **langfuse-redis** | — | Langfuse's own Redis instance |
| **langfuse-minio** | — | Object storage for Langfuse |
| **langfuse-clickhouse** | — | Analytics database for Langfuse |

### How Docker is Used

1. **`Dockerfile`** (root) — Builds the FastAPI app using a multi-stage build:
   - Stage 1: Installs dependencies using `uv` (fast Python package manager)
   - Stage 2: Lightweight Python 3.12 slim image, copies the virtual environment, runs Uvicorn with 4 workers

2. **`airflow/Dockerfile`** — Builds the Airflow service:
   - Installs Airflow 2.10.3 with PostgreSQL support
   - Includes PDF tools (Poppler, Tesseract OCR) for Docling
   - Runs `entrypoint.sh` which initializes the DB, creates an admin user, and starts the webserver + scheduler

3. **`compose.yml`** — Orchestrates everything:
   - All services share the `rag-network` bridge network
   - Persistent volumes for PostgreSQL, OpenSearch, Ollama models, Redis, and Airflow
   - Environment variables configure connections between services

---

## 5. Flow of Execution

### Application Startup (`src/main.py`)

When the FastAPI app starts, the **lifespan** context manager runs:

```
1. Load Settings (from .env + environment variables)
2. Initialize PostgreSQL (create tables if needed)
3. Initialize OpenSearch (verify connection, create indices)
4. Initialize arXiv client
5. Initialize PDF parser (Docling)
6. Initialize Jina Embeddings client
7. Initialize Ollama client
8. Initialize Langfuse tracer (if configured)
9. Initialize Redis cache client
10. Initialize Telegram bot (if configured)
11. Store all services in app.state for dependency injection
12. ── App is now ready to serve requests ──
13. On shutdown: stop Telegram bot, close database, cleanup
```

### Request Handling Flow

Every API request goes through:
```
HTTP Request
    → FastAPI Router (matches endpoint)
        → Dependency Injection (gets services from app.state)
            → Service Layer (business logic)
                → External Services (OpenSearch, Ollama, Jina, etc.)
            → Response Schema (Pydantic validation)
        → HTTP Response
```

---

## 6. The Data Ingestion Pipeline

This is how papers get **into** the system. It's managed by **Apache Airflow** and runs on a schedule (weekdays at 6 AM UTC).

### Pipeline Flow

```
┌──────────────┐    ┌──────────────────┐    ┌──────────────────┐
│    SETUP     │───▶│   FETCH PAPERS   │───▶│  INDEX PAPERS    │
│ Verify       │    │ arXiv API →      │    │ Chunk text →     │
│ services &   │    │ Download PDFs →  │    │ Generate         │
│ create index │    │ Parse with       │    │ embeddings →     │
│              │    │ Docling →        │    │ Index in         │
│              │    │ Store in         │    │ OpenSearch       │
│              │    │ PostgreSQL       │    │                  │
└──────────────┘    └──────────────────┘    └────────┬─────────┘
                                                     │
                    ┌──────────────────┐    ┌────────▼─────────┐
                    │     CLEANUP      │◀───│  DAILY REPORT    │
                    │ Remove old PDFs  │    │ Collect stats,   │
                    │ (30+ days)       │    │ log summary      │
                    └──────────────────┘    └──────────────────┘
```

### Step-by-Step

1. **Setup** (`airflow/dags/arxiv_ingestion/setup.py`)
   - Verifies PostgreSQL and OpenSearch are healthy
   - Creates the hybrid search index with proper mappings (text fields + 1024-dim vector field)
   - Creates the RRF (Reciprocal Rank Fusion) pipeline for combining search scores

2. **Fetch Papers** (`airflow/dags/arxiv_ingestion/fetching.py`)
   - Calls the arXiv API for CS.AI (Computer Science - Artificial Intelligence) papers
   - Downloads each paper's PDF
   - Parses PDFs using **Docling** (extracts sections, tables, figures, references)
   - Stores paper metadata + extracted text in **PostgreSQL** via the `PaperRepository`
   - Uses async concurrency (5 parallel downloads) with rate limiting (3s delay per arXiv guidelines)

3. **Index Papers** (`airflow/dags/arxiv_ingestion/indexing.py`)
   - Fetches recently stored papers from PostgreSQL
   - **Chunks** the text: splits into ~600-word overlapping segments (100-word overlap) respecting section boundaries
   - **Generates embeddings**: sends chunks to **Jina AI** to get 1024-dimensional vectors
   - **Indexes** each chunk (text + vector + metadata) into **OpenSearch**

4. **Report** (`airflow/dags/arxiv_ingestion/reporting.py`)
   - Collects stats: papers fetched/stored, chunks created/indexed, database totals
   - Logs a comprehensive JSON report

5. **Cleanup** — Removes cached PDFs older than 30 days

### Key Files for Ingestion

| File | What It Does |
|---|---|
| `airflow/dags/arxiv_paper_ingestion.py` | Defines the DAG (task graph) and schedule |
| `airflow/dags/arxiv_ingestion/setup.py` | Service verification and index creation |
| `airflow/dags/arxiv_ingestion/fetching.py` | arXiv API calls, PDF download & parse, DB storage |
| `airflow/dags/arxiv_ingestion/indexing.py` | Text chunking, embedding generation, OpenSearch indexing |
| `airflow/dags/arxiv_ingestion/reporting.py` | Statistics collection and logging |
| `airflow/dags/arxiv_ingestion/common.py` | Shared service initialization (cached singletons) |
| `airflow/dags/hello_world_dag.py` | Simple health-check DAG for testing |

---

## 7. How Search Works

The system supports three search modes in OpenSearch:

### BM25 (Keyword Search)
- Traditional text matching with TF-IDF scoring
- Good for exact terms and specific phrases
- Uses fuzzy matching for typo tolerance
- Boosts title matches (3x) over abstract (2x) over body (1x)

### Vector Search (Semantic Search)
- User query → Jina AI → 1024-dim embedding vector
- Finds semantically similar chunks using k-nearest-neighbor (KNN) search
- Good for conceptual questions where exact words don't match

### Hybrid Search (BM25 + Vector)
- Runs **both** BM25 and Vector search simultaneously
- Combines scores using **Reciprocal Rank Fusion (RRF)** with k=60
- Gets the best of both: exact matches AND semantic understanding
- This is the **default** and **recommended** mode

### Search Flow
```
User Query
    │
    ├──▶ [BM25 Path] Query text → OpenSearch text search → Ranked results
    │
    ├──▶ [Vector Path] Query text → Jina embedding → KNN search → Ranked results
    │
    └──▶ [RRF Fusion] Combine both ranked lists → Final ranked results
```

---

## 8. How the RAG Pipeline Works

RAG = **Retrieval-Augmented Generation**. Instead of the LLM hallucinating answers, it first retrieves relevant documents, then generates an answer grounded in those documents.

### Simple (Non-Agentic) RAG Flow (`src/routers/ask.py`)

```
1. User sends a question
2. Check Redis cache → if cached, return immediately
3. Generate query embedding (Jina AI)
4. Search OpenSearch (hybrid: BM25 + vector)
5. Get top-K relevant chunks
6. Build a prompt: system instructions + retrieved chunks + user question
7. Send prompt to Ollama (local LLM)
8. LLM generates an answer citing the papers
9. Cache the response in Redis (TTL: 6 hours)
10. Return answer + sources to user
```

### Streaming RAG (`/stream` endpoint)
- Same flow, but the LLM response streams back as **Server-Sent Events (SSE)**
- The user sees the answer being typed out in real time

---

## 9. The Agentic RAG Workflow

This is the most advanced part. Instead of a fixed pipeline, a **LangGraph agent** makes intelligent decisions about how to answer the question.

### Agent Graph

```
                    ┌─────────────┐
                    │  START      │
                    │  (query)    │
                    └──────┬──────┘
                           │
                    ┌──────▼──────┐
                    │  GUARDRAIL  │ ◄── Is this about CS/AI/ML research?
                    └──────┬──────┘
                           │
                   ┌───────┴───────┐
                   │               │
            Score ≥ 60       Score < 60
                   │               │
            ┌──────▼──────┐ ┌──────▼──────┐
            │  RETRIEVE   │ │ OUT OF      │
            │  documents  │ │ SCOPE       │──▶ Polite rejection
            └──────┬──────┘ └─────────────┘
                   │
            ┌──────▼──────┐
            │  GRADE      │ ◄── Are retrieved docs relevant?
            │  DOCUMENTS  │
            └──────┬──────┘
                   │
            ┌──────┴──────┐
            │             │
        Relevant     Not Relevant
            │             │
     ┌──────▼──────┐ ┌───▼──────────┐
     │  GENERATE   │ │  REWRITE     │
     │  ANSWER     │ │  QUERY       │──┐
     └──────┬──────┘ └──────────────┘  │
            │                          │
            ▼                    Back to RETRIEVE
         RESPONSE                (max 2 attempts)
```

### How Each Node Works

1. **Guardrail** (`nodes/guardrail_node.py`): The LLM scores (0–100) whether the query is about CS/AI/ML research. If the score is below the threshold (60), the query is rejected politely.

2. **Retrieve** (`nodes/retrieve_node.py`): Generates an embedding for the query and searches OpenSearch. Tracks how many retrieval attempts have been made (max 2).

3. **Grade Documents** (`nodes/grade_documents_node.py`): The LLM evaluates each retrieved document — is it actually relevant to the question? If not, routes to query rewriting.

4. **Rewrite Query** (`nodes/rewrite_query_node.py`): The LLM rewrites the original question to be more specific or uses different keywords, then goes back to retrieval.

5. **Generate Answer** (`nodes/generate_answer_node.py`): Uses the relevant documents as context and generates a final cited answer.

6. **Out of Scope** (`nodes/out_of_scope_node.py`): Returns a polite message explaining the system only handles CS/AI/ML research questions.

### Key Agent Files

| File | Purpose |
|---|---|
| `services/agents/agentic_rag.py` | Main orchestrator — builds and runs the LangGraph |
| `services/agents/state.py` | Defines the graph state (TypedDict with all fields) |
| `services/agents/context.py` | Runtime context injected into nodes (clients, config) |
| `services/agents/config.py` | Graph configuration (thresholds, model, top_k) |
| `services/agents/models.py` | Pydantic models for structured LLM outputs |
| `services/agents/prompts.py` | System prompts for each node's LLM call |
| `services/agents/tools.py` | LangChain tool wrapping OpenSearch retrieval |
| `services/agents/factory.py` | Factory function to create the service |
| `services/agents/nodes/*.py` | Individual node implementations |

---

## 10. API Endpoints

All endpoints are under `/api/v1/`:

| Endpoint | Method | Router File | Description |
|---|---|---|---|
| `/health` | GET | `routers/ping.py` | Health check for all services (DB, OpenSearch, Ollama) |
| `/ask` | POST | `routers/ask.py` | Standard RAG question answering |
| `/stream` | POST | `routers/ask.py` | Streaming RAG with Server-Sent Events |
| `/hybrid-search/` | POST | `routers/hybrid_search.py` | Direct search (BM25 / vector / hybrid) |
| `/ask-agentic` | POST | `routers/agentic_ask.py` | Agentic RAG with reasoning steps |
| `/feedback` | POST | `routers/agentic_ask.py` | Submit feedback on agentic answers |

---

## 11. User Interfaces

### Gradio Web UI (`gradio_app.py` + `gradio_launcher.py`)
- Runs on port **7861**
- Provides a chat-like interface for asking questions
- Supports streaming responses (answer appears as it's generated)
- Advanced options: top_k, hybrid search toggle, model selection, category filtering
- Shows sources and search metadata with the answer

### Telegram Bot (`services/telegram/bot.py`)
- Optional — enabled via `TELEGRAM_BOT_TOKEN` env variable
- Commands: `/start`, `/help`, `/search <keywords>`
- Any text message is treated as a RAG question
- Returns Markdown-formatted answers with citations
- Integrates with Redis caching

### REST API
- Direct HTTP access for programmatic use
- Used by the Gradio UI and Telegram bot under the hood

---

## 12. Observability and Caching

### Langfuse Tracing (`services/langfuse/`)
- **What it does**: Tracks every step of every RAG request — embedding time, search time, LLM generation time, token usage
- **Why**: So you can debug slow queries, monitor costs, and improve the pipeline
- **Components**:
  - `client.py` — `LangfuseTracer`: Generic tracing wrapper
  - `tracer.py` — `RAGTracer`: RAG-specific tracing (search, embedding, generation spans)
- **Dashboard**: Langfuse web UI at `http://localhost:3000`
- **Feedback loop**: Users can submit feedback (score + comment) linked to trace IDs

### Redis Caching (`services/cache/`)
- **What it does**: Caches RAG responses for 6 hours
- **Key generation**: SHA256 hash of (query + model + top_k + use_hybrid + categories)
- **Flow**: Check cache → if hit, return cached → if miss, run full pipeline → store result
- **Why**: Identical questions don't re-run the entire LLM pipeline

---

## 13. File-by-File Breakdown

### Root Files

| File | Purpose |
|---|---|
| `compose.yml` | Docker Compose — defines all 12+ services, networks, and volumes |
| `Dockerfile` | Multi-stage build for the FastAPI app (UV + Python 3.12 slim) |
| `pyproject.toml` | Project metadata, dependencies, tool configuration (ruff, pytest, mypy) |
| `Makefile` | Shortcuts: `make start`, `make stop`, `make test`, `make logs`, etc. |
| `README.md` | Course documentation, architecture, weekly progression guide |
| `gradio_launcher.py` | Simple script to launch the Gradio web UI |
| `LICENSE` | Project license |

### `src/` — Application Core

| File | Purpose |
|---|---|
| `config.py` | **Centralized configuration** — Pydantic Settings loading from `.env`. Sub-configs for arXiv, PDF parser, chunking, OpenSearch, Langfuse, Redis, Telegram. Validates DB URLs. |
| `main.py` | **FastAPI app entry point** — Lifespan handler initializes all services, registers routers, stores services in `app.state`. Runs Uvicorn on port 8000. |
| `database.py` | Lazy singleton for the database instance. `get_db_session()` context manager for transactions. |
| `dependencies.py` | **Dependency injection** — Annotated types (`SettingsDep`, `DatabaseDep`, `OpenSearchDep`, etc.) that FastAPI injects into route handlers. |
| `exceptions.py` | Custom exception hierarchy: `PaperNotFound`, `PDFParsingException`, `OpenSearchException`, `OllamaConnectionError`, `ArxivAPIRateLimitError`, etc. |
| `middlewares.py` | Logging utilities for requests/errors (placeholder for future middleware). |
| `gradio_app.py` | Gradio web interface — streams responses from `/stream` endpoint, shows sources, configurable options. |

### `src/db/` — Database Layer

| File | Purpose |
|---|---|
| `factory.py` | `make_database()` — Creates PostgreSQLDatabase from settings, calls `startup()`. |
| `interfaces/base.py` | Abstract base classes: `BaseDatabase` (startup/teardown/get_session) and `BaseRepository` (CRUD + list). |
| `interfaces/postgresql.py` | `PostgreSQLDatabase` — SQLAlchemy engine creation, connection pooling, `pool_pre_ping`, table auto-creation, session context manager with rollback. |

### `src/models/` — ORM Models

| File | Purpose |
|---|---|
| `paper.py` | `Paper` SQLAlchemy model — `papers` table with columns: arxiv_id, title, authors (JSON), abstract, categories (JSON), pdf_url, raw_text, sections (JSON), references (JSON), parser metadata, timestamps. |

### `src/repositories/` — Data Access

| File | Purpose |
|---|---|
| `paper.py` | `PaperRepository` — CRUD for papers: `create()`, `get_by_arxiv_id()`, `get_all()`, `get_processed_papers()`, `get_unprocessed_papers()`, `get_processing_stats()`, `upsert()`. |

### `src/routers/` — API Endpoints

| File | Purpose |
|---|---|
| `ping.py` | `GET /health` — Checks DB, OpenSearch, and Ollama connectivity. Returns service statuses, version, environment. |
| `ask.py` | `POST /ask` and `POST /stream` — Core RAG endpoints. Cache check → embed query → hybrid search → build prompt → LLM generate → cache result. Streaming uses SSE. |
| `hybrid_search.py` | `POST /hybrid-search/` — Direct search endpoint. Supports BM25-only, vector-only, or hybrid mode. Category filtering, pagination, latest-first sorting. |
| `agentic_ask.py` | `POST /ask-agentic` and `POST /feedback` — Agentic RAG endpoint using LangGraph. Returns reasoning steps, retrieval attempts, trace ID. Feedback submits scores to Langfuse. |

### `src/schemas/` — Data Validation Models

| File | Purpose |
|---|---|
| `ollama.py` | `RAGResponse` — Structured output model for Ollama (answer, sources, confidence, citations). |
| `api/ask.py` | `AskRequest`, `AskResponse`, `AgenticAskResponse`, `FeedbackRequest` — Request/response models for RAG endpoints. |
| `api/search.py` | `SearchRequest`, `HybridSearchRequest`, `SearchHit`, `SearchResponse` — Search endpoint models with pagination. |
| `api/health.py` | `HealthResponse`, `ServiceStatus` — Health check response models. |
| `arxiv/paper.py` | `ArxivPaper` (from API), `PaperCreate` (for DB), `PaperResponse` (from DB), `PaperSearchResponse` (paginated). |
| `database/config.py` | `PostgreSQLSettings` — DB config (url, echo, pool_size, max_overflow). |
| `embeddings/jina.py` | `JinaEmbeddingRequest`, `JinaEmbeddingResponse` — Jina API request/response models. |
| `indexing/models.py` | `ChunkMetadata`, `TextChunk` — Chunk data with offset/overlap metadata. |
| `pdf_parser/models.py` | `PaperSection`, `PaperFigure`, `PaperTable`, `PdfContent`, `ParsedPaper` — Parsed PDF structure. |

### `src/services/` — Business Logic Layer

| File | Purpose |
|---|---|
| `metadata_fetcher.py` | `MetadataFetcher` — Orchestrates full ingestion: fetch arXiv → download PDFs → parse with Docling → store in DB. Async with semaphores for concurrency control. |

#### `src/services/arxiv/` — arXiv Integration

| File | Purpose |
|---|---|
| `client.py` | `ArxivClient` — Async HTTP client for arXiv API. Fetches papers by date/category, parses XML responses. Rate-limited (3s delays). |
| `factory.py` | `make_arxiv_client()` — Creates ArxivClient from settings. |

#### `src/services/cache/` — Redis Caching

| File | Purpose |
|---|---|
| `client.py` | `CacheClient` — SHA256-based exact-match cache. `find_cached_response()` (O(1) lookup), `store_response()` (with TTL). Key = hash of query+model+top_k+hybrid+categories. |
| `factory.py` | `make_redis_client()`, `make_cache_client()` — Creates Redis client with connection pooling. |

#### `src/services/embeddings/` — Jina AI Embeddings

| File | Purpose |
|---|---|
| `jina_client.py` | `JinaEmbeddingsClient` — Calls Jina Embeddings v3 API. `embed_passages()` for documents (batch), `embed_query()` for search queries. 1024 dimensions. |
| `factory.py` | `make_embeddings_client()` — Creates fresh Jina client instances. |

#### `src/services/indexing/` — Text Chunking & Indexing

| File | Purpose |
|---|---|
| `hybrid_indexer.py` | `HybridIndexingService` — Orchestrates: chunk text → embed with Jina → index in OpenSearch. Supports batch and single paper indexing, re-indexing. |
| `text_chunker.py` | `TextChunker` — Word-based chunking (600 words, 100 overlap). Section-aware: respects paper section boundaries. Produces `TextChunk` objects with metadata. |
| `factory.py` | `make_hybrid_indexing_service()` — Creates indexing service with dependencies. |

#### `src/services/langfuse/` — Observability

| File | Purpose |
|---|---|
| `client.py` | `LangfuseTracer` — Generic tracing wrapper. Creates traces, spans, generations. Integrates with LangChain callbacks. Supports feedback submission. |
| `tracer.py` | `RAGTracer` — RAG-specific tracer. Methods: `trace_request()`, `trace_embedding()`, `trace_search()`, `trace_prompt_construction()`, `trace_generation()`. |
| `factory.py` | `make_langfuse_tracer()` — LRU-cached singleton. |

#### `src/services/ollama/` — Local LLM

| File | Purpose |
|---|---|
| `client.py` | `OllamaClient` — Async HTTP client for Ollama. `generate()`, `generate_stream()`, `generate_rag_answer()`. Tracks token usage (prompt/completion tokens, latency). |
| `prompts.py` | `RAGPromptBuilder` — Builds RAG prompts from query + retrieved chunks. `ResponseParser` — Parses structured JSON responses. |
| `prompts/rag_system.txt` | System prompt: "Base answers STRICTLY on provided excerpts, cite papers, limit to ~200 words." |
| `factory.py` | `make_ollama_client()` — LRU-cached singleton. |

#### `src/services/opensearch/` — Search Engine

| File | Purpose |
|---|---|
| `client.py` | `OpenSearchClient` — Full search client. `setup_indices()`, `search_unified()` (BM25/vector/hybrid), `bulk_index_chunks()`, `delete_paper_chunks()`. |
| `query_builder.py` | `QueryBuilder` — Constructs OpenSearch queries. Multi-match with fuzziness, category filters, boosting (title 3x, abstract 2x), highlighting. |
| `index_config_hybrid.py` | Index mapping: text fields + 1024-dim KNN vector. RRF pipeline definition (k=60). Standard + snowball analyzers. |
| `factory.py` | `make_opensearch_client()` — LRU-cached singleton. |

#### `src/services/pdf_parser/` — PDF Processing

| File | Purpose |
|---|---|
| `parser.py` | `PDFParserService` — Async PDF parsing with validation (size/page limits). |
| `docling.py` | `DoclingParser` — Docling-based converter. Extracts sections, tables, figures, references. Validates PDFs (header, size, pages). |
| `factory.py` | `make_pdf_parser_service()` — LRU-cached singleton. |

#### `src/services/telegram/` — Telegram Bot

| File | Purpose |
|---|---|
| `bot.py` | `TelegramBot` — Commands: `/start`, `/help`, `/search`. Text messages → RAG pipeline → Markdown response. Integrates caching. Source deduplication. |
| `factory.py` | `make_telegram_service()` — Creates bot if enabled in settings, returns None otherwise. |

#### `src/services/agents/` — Agentic RAG (LangGraph)

| File | Purpose |
|---|---|
| `agentic_rag.py` | `AgenticRAGService` — Builds LangGraph workflow with nodes + conditional edges. `ask()` processes questions through the full agent pipeline. |
| `state.py` | `AgentState` (TypedDict) — Graph state: messages, original/rewritten query, retrieval attempts, guardrail result, sources, grading results, metadata. |
| `context.py` | `Context` (dataclass) — Immutable runtime context injected into nodes: all client instances + configuration values. |
| `config.py` | `GraphConfig` — Pydantic model: max_retrieval_attempts (2), guardrail_threshold (60), model, temperature (0.0), top_k (3), use_hybrid (True). |
| `models.py` | Structured output models: `GuardrailScoring`, `GradeDocuments`, `SourceItem`, `ToolArtefact`, `RoutingDecision`, `GradingResult`, `ReasoningStep`. |
| `prompts.py` | System prompts for each agent step: guardrail scoring, document grading, query rewriting, answer generation. |
| `tools.py` | `create_retriever_tool()` — LangChain tool wrapping OpenSearch retrieval. |
| `factory.py` | `make_agentic_rag_service()` — Creates service with all dependencies. |
| `nodes/guardrail_node.py` | Scores query relevance (0–100) using LLM. Routes to retrieve or out-of-scope. |
| `nodes/out_of_scope_node.py` | Polite rejection for non-CS/AI/ML queries. |
| `nodes/retrieve_node.py` | Creates retrieval tool call, tracks attempt count. |
| `nodes/grade_documents_node.py` | LLM grades each retrieved document's relevance. Routes to generate or rewrite. |
| `nodes/rewrite_query_node.py` | LLM rewrites query for better retrieval. Lower temperature (0.3). |
| `nodes/generate_answer_node.py` | Generates final cited answer from relevant documents. |
| `nodes/utils.py` | Helpers: extract sources, filter messages, get latest query/context. |

### `airflow/` — Ingestion Pipeline

| File | Purpose |
|---|---|
| `Dockerfile` | Builds Airflow image with Python 3.12, Airflow 2.10.3, PDF tools (Poppler, Tesseract). |
| `entrypoint.sh` | Initializes Airflow DB, creates admin user (admin/admin), starts webserver + scheduler. |
| `requirements-airflow.txt` | Airflow-specific dependencies: httpx, sqlalchemy, docling, opensearch-py, pydantic. |
| `dags/hello_world_dag.py` | Test DAG — health check for API and database. Manual trigger. |
| `dags/arxiv_paper_ingestion.py` | Production DAG — 5-task pipeline (setup → fetch → index → report → cleanup). Weekdays 6 AM UTC. |
| `dags/arxiv_ingestion/common.py` | LRU-cached service initialization (all clients as singletons). |
| `dags/arxiv_ingestion/setup.py` | Verify services, create OpenSearch index + RRF pipeline. |
| `dags/arxiv_ingestion/fetching.py` | Fetch from arXiv API, download/parse PDFs, store in PostgreSQL. |
| `dags/arxiv_ingestion/indexing.py` | Chunk text, generate Jina embeddings, index in OpenSearch. |
| `dags/arxiv_ingestion/reporting.py` | Collect stats from all tasks, log JSON report. |

### `tests/` — Test Suite

| File | Purpose |
|---|---|
| `conftest.py` | Root pytest configuration. |
| `api/conftest.py` | Creates async test client with mocked services (DB, OpenSearch, Ollama, etc.). |
| `api/routers/test_ping.py` | Tests health endpoint returns correct structure. |
| `api/routers/test_ask.py` | Tests `/ask` and `/stream` — basic queries, hybrid search, categories, validation errors. |
| `api/routers/test_hybrid_search.py` | Tests search — basic, latest papers, categories, pagination, all parameters. |
| `api/routers/test_agentic_ask.py` | Tests agentic endpoint — success, error handling, reasoning steps, query rewriting. |
| `integration/test_services.py` | Integration tests for real arXiv/OpenSearch connections. |
| `unit/test_config.py` | Tests settings initialization and defaults. |
| `unit/schemas/test_search.py` | Tests search schema validation. |
| `unit/services/test_arxiv_client.py` | Tests arXiv client with mock XML responses. |
| `unit/services/test_metadata_fetcher.py` | Tests metadata fetcher initialization and rate limiting. |
| `unit/services/test_opensearch_query_builder.py` | Tests query builder output. |

### `notebooks/` — Weekly Learning Notebooks

| Notebook | Week | Topic |
|---|---|---|
| `week1/week1_setup.ipynb` | 1 | Infrastructure setup — Docker, FastAPI, PostgreSQL, OpenSearch |
| `week2/week2_arxiv_integration.ipynb` | 2 | arXiv API integration, PDF parsing, data ingestion |
| `week3/week3_opensearch.ipynb` | 3 | OpenSearch keyword search (BM25) |
| `week4/week4_hybrid_search.ipynb` | 4 | Hybrid search — chunking, embeddings, RRF fusion |
| `week5/week5_complete_rag_system.ipynb` | 5 | Complete RAG — Ollama LLM, streaming, Gradio UI |
| `week6/week6_cache_testing.ipynb` | 6 | Production — Langfuse tracing, Redis caching |
| `week7/week7_agentic_rag.ipynb` | 7 | Agentic RAG — LangGraph, Telegram bot |

---

## 15. How the Notebooks Relate to `src/` (The Build Journey)

The notebooks are **not** just documentation — they are the **guided development labs** where each week's `src/` code is built, tested, and validated. The project follows a progressive pattern:

> **Each week introduces new `src/` modules → the notebook tests and demonstrates those modules → the code stays in `src/` as production code.**

Here's exactly how each notebook maps to the source code:

---

### Week 1 — Infrastructure Verification (No `src/` imports)

**Notebook**: `week1_setup.ipynb` (39 cells)
**What it does**: Pure infrastructure health checking. No code is built — it verifies that Docker services are running correctly.

**Cells cover**:
- Python version check (3.12+), Docker/UV verification
- HTTP health checks to every service: FastAPI (`:8000`), PostgreSQL (`:5432`), OpenSearch (`:9200`), Ollama (`:11434`), Airflow (`:8080`)
- Direct `psycopg2` connection to PostgreSQL to inspect tables
- Ollama model pull and test generation
- OpenSearch Dashboards API test

**`src/` modules introduced this week**:
| src/ File | What's Built |
|---|---|
| `src/main.py` | FastAPI app skeleton + lifespan handler |
| `src/config.py` | Pydantic Settings for centralized config |
| `src/database.py` | Database singleton manager |
| `src/db/interfaces/base.py` | Abstract DB interface |
| `src/db/interfaces/postgresql.py` | SQLAlchemy PostgreSQL implementation |
| `src/db/factory.py` | Database factory function |
| `src/routers/ping.py` | `/health` endpoint |
| `src/dependencies.py` | FastAPI dependency injection setup |
| `src/exceptions.py` | Custom exception hierarchy |

**Relationship**: The notebook **validates** the infrastructure that these `src/` files connect to, but doesn't import them directly. It uses raw HTTP calls and `psycopg2` instead.

---

### Week 2 — arXiv API + PDF Parsing (First `src/` imports)

**Notebook**: `week2_arxiv_integration.ipynb` (20 cells)
**What it does**: Tests the arXiv client, PDF parsing pipeline, and database storage — all by importing directly from `src/`.

**Key code cells**:
```python
# Cell: Create arXiv client from src/
from src.services.arxiv.factory import make_arxiv_client
papers = await arxiv_client.fetch_papers(max_results=2, sort_by="submittedDate")

# Cell: Parse PDFs using Docling from src/
from src.services.pdf_parser.factory import make_pdf_parser_service
pdf_content = await pdf_parser.parse_pdf(test_pdf)

# Cell: Store papers in PostgreSQL from src/
from src.db.factory import make_database
from src.repositories.paper import PaperRepository
from src.schemas.arxiv.paper import PaperCreate
stored_paper = paper_repo.upsert(paper_create)

# Cell: Full pipeline from src/
from src.services.metadata_fetcher import make_metadata_fetcher
```

**`src/` modules introduced this week**:
| src/ File | What's Built |
|---|---|
| `src/services/arxiv/client.py` | `ArxivClient` — async HTTP client for arXiv API with rate limiting |
| `src/services/arxiv/factory.py` | Factory function for arXiv client |
| `src/services/pdf_parser/parser.py` | `PDFParserService` — async PDF parsing |
| `src/services/pdf_parser/docling.py` | `DoclingParser` — Docling-based PDF converter |
| `src/services/pdf_parser/factory.py` | Factory function for PDF parser |
| `src/services/metadata_fetcher.py` | `MetadataFetcher` — orchestrates full ingestion pipeline |
| `src/models/paper.py` | `Paper` SQLAlchemy ORM model |
| `src/repositories/paper.py` | `PaperRepository` — CRUD operations |
| `src/schemas/arxiv/paper.py` | `ArxivPaper`, `PaperCreate`, `PaperResponse` schemas |
| `src/schemas/pdf_parser/models.py` | `PaperSection`, `PdfContent`, `ParsedPaper` schemas |
| `airflow/dags/arxiv_paper_ingestion.py` | Production DAG for daily ingestion |
| `airflow/dags/arxiv_ingestion/*.py` | Pipeline task modules (setup, fetching, indexing, reporting) |

**Relationship**: The notebook **directly imports and tests** the freshly built `src/` modules. Each cell validates one part of the pipeline: API → PDF → DB.

---

### Week 3 — OpenSearch & BM25 Search (Search layer added)

**Notebook**: `week3_opensearch.ipynb` (32 cells)
**What it does**: Sets up OpenSearch integration, creates indices, migrates papers from PostgreSQL to OpenSearch, and tests BM25 search.

**Key code cells**:
```python
# Cell: Create OpenSearch client from src/
from src.services.opensearch.factory import make_opensearch_client
opensearch_client = make_opensearch_client()
# Override host for notebook (container name → localhost)
opensearch_client.host = "http://localhost:9200"

# Cell: Create index with proper mappings
# Cell: Migrate papers from DB to OpenSearch
# Cell: Test BM25 search with field boosting (title 3x, abstract 2x)
# Cell: Test highlighting, pagination, category filtering
# Cell: Test two-letter queries (AI, ML, NN)
```

**`src/` modules introduced this week**:
| src/ File | What's Built |
|---|---|
| `src/services/opensearch/client.py` | `OpenSearchClient` — unified search client |
| `src/services/opensearch/query_builder.py` | `QueryBuilder` — constructs OpenSearch queries |
| `src/services/opensearch/index_config_hybrid.py` | Index mappings + RRF pipeline definition |
| `src/services/opensearch/factory.py` | Factory function for OpenSearch client |
| `src/routers/hybrid_search.py` | `POST /hybrid-search/` endpoint |
| `src/schemas/api/search.py` | `SearchRequest`, `SearchHit`, `SearchResponse` |

**Relationship**: The notebook imports `src/services/opensearch/` to create indices and run searches. Also tests the new `/hybrid-search/` API endpoint via HTTP.

---

### Week 4 — Chunking + Embeddings + Hybrid Search (The big leap)

**Notebook**: `week4_hybrid_search.ipynb` (26 cells)
**What it does**: Implements intelligent text chunking, generates Jina AI embeddings, and combines BM25 + vector search with RRF fusion.

**Key code cells**:
```python
# Cell: Load papers from database
from src.db.factory import make_database
from src.models.paper import Paper
papers = session.query(Paper).filter(Paper.raw_text != None).limit(3).all()

# Cell: Section-based chunking (prototyped in notebook)
def section_based_chunking(text, sections_data=None, target_words=600, overlap_words=100):
    # Intelligent chunking that respects document structure
    # This logic becomes src/services/indexing/text_chunker.py

# Cell: Jina embeddings (prototyped in notebook)
class JinaEmbeddingsGenerator:
    # Calls Jina API for 1024-dim embeddings
    # This logic becomes src/services/embeddings/jina_client.py

# Cell: Hybrid search test
opensearch_client.search_unified(query="transformers", query_embedding=vector, use_hybrid=True)
```

**`src/` modules introduced this week**:
| src/ File | What's Built |
|---|---|
| `src/services/embeddings/jina_client.py` | `JinaEmbeddingsClient` — Jina AI v3 embeddings |
| `src/services/embeddings/factory.py` | Factory function for embeddings client |
| `src/services/indexing/text_chunker.py` | `TextChunker` — section-aware word-based chunking |
| `src/services/indexing/hybrid_indexer.py` | `HybridIndexingService` — chunk → embed → index pipeline |
| `src/services/indexing/factory.py` | Factory function for indexing service |
| `src/schemas/embeddings/jina.py` | Jina API request/response schemas |
| `src/schemas/indexing/models.py` | `TextChunk`, `ChunkMetadata` schemas |

**Relationship**: This is the most interesting week — the notebook **prototypes** chunking and embedding logic that then gets formalized into `src/services/indexing/` and `src/services/embeddings/`. The notebook is like a sandbox where the algorithms are developed before becoming production code.

---

### Week 5 — Complete RAG with Ollama (LLM integration)

**Notebook**: `week5_complete_rag_system.ipynb` (21 cells)
**What it does**: Tests the full RAG pipeline via HTTP endpoints — no direct `src/` imports. Everything is tested through the API.

**Key code cells**:
```python
# Cell: Check available Ollama models
requests.get("http://localhost:11434/api/tags")

# Cell: Test RAG endpoint
response = requests.post("http://localhost:8000/api/v1/ask", json={
    "query": "What are transformers in machine learning?",
    "top_k": 3, "use_hybrid": True, "model": "llama3.2:1b"
})
# Returns: answer + sources + chunks_used + search_mode

# Cell: Test streaming endpoint
response = requests.post("http://localhost:8000/api/v1/stream", json={...}, stream=True)
# Real-time Server-Sent Events
```

**`src/` modules introduced this week**:
| src/ File | What's Built |
|---|---|
| `src/services/ollama/client.py` | `OllamaClient` — async Ollama HTTP client |
| `src/services/ollama/prompts.py` | `RAGPromptBuilder` — prompt construction |
| `src/services/ollama/prompts/rag_system.txt` | System prompt for RAG answers |
| `src/services/ollama/factory.py` | Factory function for Ollama client |
| `src/routers/ask.py` | `POST /ask` and `POST /stream` endpoints |
| `src/schemas/api/ask.py` | `AskRequest`, `AskResponse` schemas |
| `src/schemas/ollama.py` | `RAGResponse` schema |
| `src/gradio_app.py` | Gradio web UI |
| `gradio_launcher.py` | Gradio launcher script |

**Relationship**: The notebook tests everything via HTTP because the full RAG pipeline is now wired end-to-end in `src/`. The notebook validates the API contract rather than importing modules directly. Performance benchmarking shows 15-20s end-to-end.

---

### Week 6 — Caching & Observability (Production hardening)

**Notebook**: `week6_cache_testing.ipynb` (12 cells)
**What it does**: Demonstrates Redis caching (150-400x speedup) and Langfuse tracing. Tests via HTTP.

**Key code cells**:
```python
# Cell: First query — cache MISS (~15-20 seconds)
response = requests.post("http://localhost:8000/api/v1/ask", json={
    "query": "What are the latest advances in transformer models?"
})
# Full pipeline executes, result cached

# Cell: Same query — cache HIT (~50-100ms)
response = requests.post("http://localhost:8000/api/v1/ask", json={
    "query": "What are the latest advances in transformer models?"
})
# Instant response from Redis! 150-400x faster!

# Cell: Check Langfuse traces at http://localhost:3000
```

**`src/` modules introduced this week**:
| src/ File | What's Built |
|---|---|
| `src/services/cache/client.py` | `CacheClient` — SHA256-based Redis cache |
| `src/services/cache/factory.py` | Factory functions for Redis + cache client |
| `src/services/langfuse/client.py` | `LangfuseTracer` — generic tracing wrapper |
| `src/services/langfuse/tracer.py` | `RAGTracer` — RAG-specific tracing |
| `src/services/langfuse/factory.py` | Factory for Langfuse tracer |

**Relationship**: The notebook is a **before/after demo**. It doesn't import from `src/` — it demonstrates the performance difference through identical API calls. The caching and tracing logic is integrated directly into the existing `src/routers/ask.py` endpoint.

---

### Week 7 — Agentic RAG + Telegram Bot (Intelligence layer)

**Notebook**: `week7_agentic_rag.ipynb` (18 cells)
**What it does**: Tests the agentic RAG with three scenarios: out-of-scope rejection, successful retrieval, and query rewriting.

**Key code cells**:
```python
# Cell: Baseline — traditional RAG (for comparison)
requests.post("http://localhost:8000/api/v1/ask", json={"query": "..."})

# Cell: Scenario 1 — Out-of-scope query
response = requests.post("http://localhost:8000/api/v1/ask-agentic", json={
    "query": "What is a dog?"
})
# Guardrail scores 25/100 → REJECTED without retrieval
# reasoning_steps: ["Validated query scope: score 25/100 - out of scope"]
# retrieval_attempts: 0

# Cell: Scenario 2 — Successful retrieval
response = requests.post("http://localhost:8000/api/v1/ask-agentic", json={
    "query": "What are transformers in machine learning?"
})
# Guardrail passes → retrieve → grade → generate
# Shows full reasoning chain

# Cell: Scenario 3 — Query rewriting
response = requests.post("http://localhost:8000/api/v1/ask-agentic", json={
    "query": "Tell me about ML stuff"
})
# Vague query → retrieves → documents not relevant → rewrites query → retries
# rewritten_query: "What are machine learning algorithms and applications?"
# retrieval_attempts: 2
```

**`src/` modules introduced this week**:
| src/ File | What's Built |
|---|---|
| `src/services/agents/agentic_rag.py` | `AgenticRAGService` — LangGraph workflow |
| `src/services/agents/state.py` | `AgentState` — graph state definition |
| `src/services/agents/context.py` | `Context` — runtime dependency injection |
| `src/services/agents/config.py` | `GraphConfig` — agent configuration |
| `src/services/agents/models.py` | Structured output models (`GuardrailScoring`, etc.) |
| `src/services/agents/prompts.py` | System prompts for each agent node |
| `src/services/agents/tools.py` | LangChain retriever tool |
| `src/services/agents/factory.py` | Factory for agentic RAG service |
| `src/services/agents/nodes/guardrail_node.py` | Guardrail scoring node |
| `src/services/agents/nodes/out_of_scope_node.py` | Rejection node |
| `src/services/agents/nodes/retrieve_node.py` | Retrieval node |
| `src/services/agents/nodes/grade_documents_node.py` | Document grading node |
| `src/services/agents/nodes/rewrite_query_node.py` | Query rewriting node |
| `src/services/agents/nodes/generate_answer_node.py` | Answer generation node |
| `src/services/agents/nodes/utils.py` | Shared utilities |
| `src/routers/agentic_ask.py` | `POST /ask-agentic` + `POST /feedback` endpoints |
| `src/services/telegram/bot.py` | `TelegramBot` — Telegram chat interface |
| `src/services/telegram/factory.py` | Factory for Telegram service |

**Relationship**: The notebook tests the new `/ask-agentic` endpoint via HTTP, comparing it against the traditional `/ask`. The entire `src/services/agents/` directory (~750 lines) is the production code built this week.

---

### Summary: The Build Progression

```
Week 1: Infrastructure  ──┐
   (no src/ code tested)   │
                           ▼
Week 2: Ingestion Layer  ──┐  src/services/arxiv/
   (imports arxiv, pdf,    │  src/services/pdf_parser/
    db, repositories)      │  src/repositories/
                           ▼
Week 3: Search Layer     ──┐  src/services/opensearch/
   (imports opensearch)    │  src/routers/hybrid_search.py
                           ▼
Week 4: Embeddings       ──┐  src/services/embeddings/
   (prototypes chunking    │  src/services/indexing/
    & embeddings, then     │
    formalizes in src/)    ▼
Week 5: LLM + RAG       ──┐  src/services/ollama/
   (tests via HTTP API)    │  src/routers/ask.py
                           │  src/gradio_app.py
                           ▼
Week 6: Production       ──┐  src/services/cache/
   (tests via HTTP API)    │  src/services/langfuse/
                           ▼
Week 7: Agent + Bot      ──┘  src/services/agents/ (entire directory)
   (tests via HTTP API)       src/routers/agentic_ask.py
                              src/services/telegram/
```

**Pattern**: Early weeks (2-4) import `src/` directly in notebooks to build/test individual modules. Later weeks (5-7) test via HTTP API because the full system is wired together in `src/main.py`.

---

## 14. How Everything Connects (End-to-End)

### Phase 1: Data enters the system
```
arXiv API  ──▶  Airflow DAG  ──▶  Download PDFs  ──▶  Docling Parser
                                                            │
                                                            ▼
                                                   Extract text, sections,
                                                   tables, references
                                                            │
                                    ┌───────────────────────┤
                                    ▼                       ▼
                              PostgreSQL              TextChunker
                          (full metadata +          (600-word chunks
                           raw text)                 with overlap)
                                                            │
                                                            ▼
                                                     Jina Embeddings
                                                    (1024-dim vectors)
                                                            │
                                                            ▼
                                                      OpenSearch
                                                  (text + vectors
                                                   per chunk)
```

### Phase 2: User asks a question
```
User Question
     │
     ▼
┌─────────────────────────────────────────────────────┐
│              Which endpoint?                         │
├──────────────┬──────────────┬────────────────────────┤
│  /ask        │  /stream     │  /ask-agentic          │
│  (simple)    │  (streaming) │  (intelligent agent)   │
└──────┬───────┴──────┬───────┴──────────┬─────────────┘
       │              │                  │
       ▼              ▼                  ▼
  ┌─────────┐   ┌─────────┐   ┌──────────────────┐
  │ Check   │   │ Check   │   │ Guardrail check  │
  │ Redis   │   │ Redis   │   │ (is it CS/AI?)   │
  │ Cache   │   │ Cache   │   │       │          │
  └────┬────┘   └────┬────┘   │  Retrieve docs   │
       │              │        │       │          │
       ▼              ▼        │  Grade relevance │
  Embed query    Embed query   │       │          │
  (Jina)         (Jina)        │  Rewrite query?  │
       │              │        │       │          │
       ▼              ▼        │  Generate answer │
  Search OS      Search OS    └──────────────────┘
  (hybrid)       (hybrid)
       │              │
       ▼              ▼
  Build prompt   Build prompt
       │              │
       ▼              ▼
  Ollama LLM     Ollama LLM
  (generate)     (stream)
       │              │
       ▼              ▼
  Cache result   Stream SSE
       │          chunks
       ▼              │
  JSON Response  Real-time
                 response
```

### Phase 3: Observability
```
Every step above generates traces in Langfuse:
  - Request received (trace start)
  - Embedding generation (span: duration, model)
  - Search execution (span: mode, results count)
  - Prompt construction (span: token count)
  - LLM generation (generation: tokens, latency, model)
  - Response sent (trace end)

User can submit feedback → linked to trace via trace_id
All visible in Langfuse dashboard (http://localhost:3000)
```

---

## Summary

This project is a **complete, production-ready RAG system** that:

1. **Ingests** research papers automatically from arXiv (Airflow + Docling)
2. **Stores** metadata in PostgreSQL and searchable chunks in OpenSearch
3. **Searches** using hybrid BM25 + vector search with RRF fusion
4. **Answers** questions using a local LLM (Ollama) grounded in retrieved papers
5. **Reasons** intelligently using an agentic workflow (LangGraph) that can grade documents and rewrite queries
6. **Caches** responses in Redis for performance
7. **Traces** every operation in Langfuse for observability
8. **Serves** users via REST API, Gradio web UI, and Telegram bot
9. **Runs** entirely in Docker containers orchestrated by Docker Compose
