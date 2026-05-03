from collections import Counter
from datetime import datetime, time, timedelta, timezone
from typing import Any, Dict, List
from uuid import uuid4

import httpx
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import text

from src.dependencies import OpenSearchDep, SessionDep, SettingsDep
from src.models.paper import Paper

router = APIRouter(prefix="/status", tags=["status"])


class TriggerIngestionRequest(BaseModel):
    target_date: str | None = Field(
        None,
        description="Optional paper submission date to ingest, formatted YYYY-MM-DD. The DAG logical date will be target_date + 1 day.",
        pattern=r"^\d{4}-\d{2}-\d{2}$",
    )


def _paper_row(paper: Paper, chunk_count: int = 0) -> Dict[str, Any]:
    arxiv_id_clean = paper.arxiv_id.split("v")[0] if "v" in paper.arxiv_id else paper.arxiv_id
    return {
        "arxiv_id": paper.arxiv_id,
        "title": paper.title,
        "published_date": paper.published_date.isoformat() if paper.published_date else None,
        "pdf_processed": bool(paper.pdf_processed),
        "has_text": bool(paper.raw_text),
        "text_chars": len(paper.raw_text) if paper.raw_text else 0,
        "chunk_count": chunk_count,
        "pdf_url": paper.pdf_url or f"https://arxiv.org/pdf/{arxiv_id_clean}.pdf",
    }


@router.get("/papers")
async def paper_index_status(session: SessionDep, opensearch_client: OpenSearchDep, settings: SettingsDep) -> Dict[str, Any]:
    """Return paper ingestion/indexing status for the UI."""
    try:
        papers = session.query(Paper).order_by(Paper.published_date.desc()).all()

        chunk_counts: Counter[str] = Counter()
        chunk_docs = 0
        index_name = opensearch_client.index_name

        if opensearch_client.client.indices.exists(index=index_name):
            agg_body = {
                "size": 0,
                "aggs": {
                    "papers": {
                        "terms": {
                            "field": "arxiv_id",
                            "size": 1000,
                        }
                    }
                },
            }
            response = opensearch_client.client.search(index=index_name, body=agg_body)
            chunk_docs = response["hits"]["total"]["value"]
            for bucket in response["aggregations"]["papers"]["buckets"]:
                chunk_counts[bucket["key"]] = bucket["doc_count"]

        chunked_papers = [_paper_row(paper, chunk_counts[paper.arxiv_id]) for paper in papers if chunk_counts[paper.arxiv_id] > 0]
        postgres_only_papers = [_paper_row(paper) for paper in papers if chunk_counts[paper.arxiv_id] == 0]

        airflow_row = (
            session.execute(
                text(
                    """
                    select dag_id, is_paused, next_dagrun, next_dagrun_create_after, timetable_description
                    from dag
                    where dag_id = 'arxiv_paper_ingestion'
                    """
                )
            )
            .mappings()
            .first()
        )

        airflow = None
        if airflow_row:
            airflow = {
                "dag_id": airflow_row["dag_id"],
                "is_paused": airflow_row["is_paused"],
                "next_dagrun": airflow_row["next_dagrun"].isoformat() if airflow_row["next_dagrun"] else None,
                "next_run_create_after": (
                    airflow_row["next_dagrun_create_after"].isoformat() if airflow_row["next_dagrun_create_after"] else None
                ),
                "schedule": airflow_row["timetable_description"],
            }

        return {
            "summary": {
                "postgres_papers": len(papers),
                "postgres_processed_papers": sum(1 for paper in papers if paper.pdf_processed),
                "postgres_papers_with_text": sum(1 for paper in papers if paper.raw_text),
                "opensearch_chunked_papers": len(chunked_papers),
                "opensearch_chunks": chunk_docs,
                "postgres_only_papers": len(postgres_only_papers),
            },
            "chunked_papers": chunked_papers,
            "postgres_only_papers": postgres_only_papers,
            "airflow": airflow,
            "links": {
                "dashboard": "http://localhost:8000/dashboard",
                "api_docs": "http://localhost:8000/docs",
                "airflow": "http://localhost:8080",
                "opensearch_dashboards": "http://localhost:5601",
                "opensearch": "http://localhost:9200",
                "langfuse": settings.langfuse.host,
                "gradio": "http://localhost:7861",
                "postgres": "localhost:5434",
            },
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) from e


@router.post("/ingestion/trigger")
async def trigger_ingestion(request: TriggerIngestionRequest) -> Dict[str, Any]:
    """Trigger the Airflow arXiv ingestion DAG."""
    try:
        if request.target_date:
            target_date = datetime.strptime(request.target_date, "%Y-%m-%d").date()
            now_time = datetime.now(timezone.utc).time().replace(microsecond=0)
            logical_date = datetime.combine(target_date + timedelta(days=1), now_time, timezone.utc)
            run_label = request.target_date.replace("-", "")
        else:
            logical_date = datetime.now(timezone.utc).replace(microsecond=0)
            run_label = "latest"

        run_id = f"manual_ui_{run_label}_{uuid4().hex[:8]}"
        payload = {
            "dag_run_id": run_id,
            "logical_date": logical_date.isoformat().replace("+00:00", "Z"),
            "conf": {"triggered_from": "dashboard"},
        }

        async with httpx.AsyncClient(timeout=20.0) as client:
            response = await client.post(
                "http://airflow:8080/api/v1/dags/arxiv_paper_ingestion/dagRuns",
                json=payload,
                auth=("admin", "admin"),
            )

        if response.status_code >= 400:
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Airflow trigger failed: {response.text}",
            )

        return {
            "status": "triggered",
            "dag_id": "arxiv_paper_ingestion",
            "run_id": run_id,
            "logical_date": payload["logical_date"],
            "target_date": request.target_date,
            "airflow_response": response.json(),
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to trigger ingestion: {e}") from e
