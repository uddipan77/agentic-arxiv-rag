# Agentic arXiv RAG

A local research-paper RAG platform for ingesting arXiv papers, indexing them with hybrid search, and querying them through a larger dashboard UI.

Author: Uddipan Basu Bir, Contact via uddipanbb95@gmail.com

## What Problem This Solves

Researchers and engineers often collect papers faster than they can read, organize, and query them. PDFs are also hard to search semantically once they are scattered across browser tabs, download folders, and notes.

This project targets that workflow by turning daily arXiv papers into a searchable local knowledge base:

- Airflow fetches papers for a target date.
- PDFs are downloaded and parsed into text.
- PostgreSQL stores paper metadata and parsed text.
- OpenSearch stores searchable chunks with BM25 and vector embeddings.
- Jina AI creates embeddings.
- Ollama generates local LLM answers.
- Redis caches repeated answers.
- Langfuse traces RAG calls.
- A custom dashboard shows chat, sources, ingestion state, and service links.

## Dashboard UI

The main UI is served by FastAPI at:

```text
http://localhost:8000/dashboard
```

### Chat

![Dashboard chat](readmeimages/one.png)

The Chat tab is the main query interface. It supports:

- Asking questions over indexed arXiv papers.
- Choosing the answer endpoint:
  - `/stream`: best for the dashboard; streams tokens as Ollama generates them.
  - `/ask`: simple JSON response; waits for the full answer.
  - `/ask-agentic`: slower agentic flow with guardrail, retrieval, grading, optional rewrite, and answer generation.
- Selecting retrieval settings:
  - top-k chunks
  - hybrid BM25 + vector search
  - Ollama model
  - categories
- Restricting `/ask` and `/stream` to selected source papers.
- Viewing local browser chat history.

Chat history is stored only in browser `localStorage`. It is not stored in PostgreSQL and is not sent back as conversation memory. Each backend RAG call is independent unless the user includes prior context in the question.

### Sources

![Dashboard sources](readmeimages/two.png)

The Sources tab shows the current ingestion/indexing state:

- total papers in PostgreSQL
- papers with parsed text
- chunked papers in OpenSearch
- total OpenSearch chunks
- PostgreSQL-only papers that are not indexed yet
- processed PDFs

Each source row can be selected, queried, or opened as an arXiv PDF. The tab also makes it clear which papers are only metadata rows in PostgreSQL and which ones are fully chunked into OpenSearch.

### Operations

The Operations tab is used to monitor and trigger ingestion:

- view Airflow DAG state and next run information
- manually trigger ingestion for a target paper date
- inspect current paper/indexing counts

When using the dashboard trigger, choose the arXiv submission date you want to ingest. The backend handles Airflow's logical date convention for this project.

### Links

![Dashboard service links](readmeimages/three.png)

The Links tab provides shortcuts to the local services:

- FastAPI dashboard
- FastAPI docs
- Airflow
- OpenSearch Dashboards
- OpenSearch API
- Langfuse
- optional Gradio UI
- PostgreSQL connection info

## System Workflow

```text
User / Schedule
      |
      v
Airflow DAG: arxiv_paper_ingestion
      |
      v
Fetch arXiv metadata for target date
      |
      v
Download PDFs into Airflow container cache
      |
      v
Parse PDFs with Docling
      |
      v
Store metadata + parsed text in PostgreSQL
      |
      v
Chunk parsed text
      |
      v
Generate Jina embeddings
      |
      v
Index chunks in OpenSearch
      |
      v
Dashboard / API asks questions
      |
      v
Retrieve chunks -> build prompt -> Ollama answer
      |
      v
Redis cache + Langfuse traces
```

PostgreSQL is the source of truth for paper metadata and parsed text. OpenSearch is the retrieval index for chunks and embeddings. OpenSearch does not store the original PDFs.

## Main Services

| Service | Role | Local URL / Connection |
| --- | --- | --- |
| FastAPI | RAG API and dashboard host | `http://localhost:8000` |
| Dashboard UI | Main custom UI | `http://localhost:8000/dashboard` |
| API docs | Interactive Swagger docs | `http://localhost:8000/docs` |
| Airflow | Scheduled/manual ingestion DAGs | `http://localhost:8080` |
| PostgreSQL | Paper metadata and parsed text | `localhost:5434`, db `rag_db`, user `rag_user` |
| OpenSearch | Hybrid BM25/vector chunk search | `http://localhost:9200` |
| OpenSearch Dashboards | OpenSearch index UI | `http://localhost:5601` |
| Redis | RAG response cache | `localhost:6379` |
| Ollama | Local LLM runtime | `http://localhost:11434` |
| Langfuse | Observability/tracing | local `http://localhost:3001` or cloud Langfuse |
| Gradio | Legacy/simple UI, optional | `http://localhost:7861` when started manually |

Default Airflow login:

```text
username: admin
password: admin
```

## API Endpoints

| Endpoint | Purpose |
| --- | --- |
| `GET /dashboard` | Custom dashboard UI |
| `GET /api/v1/health` | API, DB, OpenSearch, and Ollama health |
| `GET /api/v1/status/papers` | Paper and indexing status for the dashboard |
| `POST /api/v1/status/ingestion/trigger` | Trigger Airflow ingestion from the dashboard |
| `POST /api/v1/hybrid-search/` | Search chunks with BM25/vector hybrid search |
| `POST /api/v1/ask` | Standard full-response RAG answer |
| `POST /api/v1/stream` | Streaming RAG answer |
| `POST /api/v1/ask-agentic` | Agentic RAG workflow |

## Repository Layout

```text
.
|-- airflow/              # Airflow image, DAGs, and ingestion task modules
|-- src/                  # FastAPI app, routers, services, schemas, models
|-- static/dashboard.html # Runtime dashboard UI
|-- readmeimages/         # README screenshots
|-- tests/                # Tests
|-- compose.yml           # Local Docker Compose stack
|-- Dockerfile            # FastAPI image
|-- pyproject.toml        # Python dependencies
|-- .env.example          # Example environment configuration
```

The notebooks are course/demo material and are not required by the running Docker workflow.

## Prerequisites

- Docker Desktop with Docker Compose v2
- Python 3.12 and `uv` for optional local development
- Jina AI API key for embeddings
- Langfuse credentials if tracing is enabled
- Enough RAM for OpenSearch, Airflow, Ollama, and Docling PDF parsing

For local LLM answering, pull the configured Ollama model after the stack starts:

```powershell
docker exec rag-ollama ollama pull llama3.2:1b
```

## Environment Setup

Create a local `.env` file:

```powershell
copy .env.example .env
```

Then edit `.env`.

Required for indexing:

```env
JINA_API_KEY=your_jina_key_here
```

Recommended for local development:

```env
TELEGRAM__ENABLED=false
OLLAMA_MODEL=llama3.2:1b
ARXIV__MAX_RESULTS=15
ARXIV__TIMEOUT_SECONDS=60
PDF_PARSER__MAX_PAGES=30
```

Langfuse tracing can use local Langfuse or Langfuse Cloud. For this codebase, the application settings use the nested `LANGFUSE__` form:

```env
LANGFUSE__ENABLED=true
LANGFUSE__HOST=https://cloud.langfuse.com
LANGFUSE__PUBLIC_KEY=your_public_key
LANGFUSE__SECRET_KEY=your_secret_key
```

If you want to use the local Langfuse services from Docker Compose, keep the Langfuse server values from `.env.example` and open:

```text
http://localhost:3001
```

## Run With Docker

Start the core RAG stack:

```powershell
docker compose up --build -d postgres opensearch opensearch-dashboards redis ollama api airflow
```

For the full stack including self-hosted Langfuse services:

```powershell
docker compose up --build -d
```

Check containers:

```powershell
docker compose ps
```

Check API health:

```powershell
curl.exe http://localhost:8000/api/v1/health
```

Open the dashboard:

```text
http://localhost:8000/dashboard
```

## Before Using the UI

1. Confirm the API is healthy at `http://localhost:8000/api/v1/health`.
2. Confirm Airflow is healthy at `http://localhost:8080`.
3. Pull the Ollama model:

   ```powershell
   docker exec rag-ollama ollama pull llama3.2:1b
   ```

4. Trigger ingestion from the dashboard Operations tab or wait for the scheduled Airflow DAG.
5. Refresh the Sources tab after the DAG finishes.
6. Ask questions from the Chat tab once at least one paper is chunked in OpenSearch.

## Ingestion Behavior

The Airflow DAG is:

```text
arxiv_paper_ingestion
```

It runs Monday through Friday at 06:00 UTC and can also be triggered manually from the dashboard.

Important behavior:

- Airflow determines the target paper date from the DAG execution date.
- The dashboard trigger lets the user choose the desired paper submission date.
- PDFs are downloaded into the Airflow container cache path configured by `ARXIV__PDF_CACHE_DIR`.
- Parsed text is stored in PostgreSQL.
- OpenSearch only receives chunks after PDF parsing and chunking succeed.
- Docker volumes persist across machine restarts and `docker compose down`.
- `docker compose down -v` deletes persisted data volumes.

## Known Operational Notes

- Docling PDF parsing is CPU and memory intensive.
- Very large PDFs may be skipped by `PDF_PARSER__MAX_PAGES` or `PDF_PARSER__MAX_FILE_SIZE_MB`.
- arXiv API calls can timeout; Airflow retries failed tasks.
- Hugging Face model downloads for Docling can be slower without an HF token.
- OpenSearch stores chunks, not complete source PDFs.
- PostgreSQL stores the paper rows and parsed text.
- Dashboard chat history is browser-local only.

## Optional Local Development

Install dependencies locally:

```powershell
uv sync --python 3.12
```

Run syntax checks:

```powershell
uv run python -m py_compile src\main.py src\routers\status.py src\gradio_app.py
```

Run the optional Gradio UI after the API is running:

```powershell
uv run python gradio_launcher.py
```

Then open:

```text
http://localhost:7861
```

## Stop Services

Stop containers while keeping data:

```powershell
docker compose down
```

Stop containers and delete persisted volumes:

```powershell
docker compose down -v
```

Use `down -v` only when you intentionally want to remove PostgreSQL, OpenSearch, Redis, Ollama, Airflow, and Langfuse persisted data.
