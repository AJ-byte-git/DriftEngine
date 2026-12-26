"""
app/routers/jobs_api.py
───────────────────────
Job state and queue depth.

    GET /jobs/{job_id}          status, running node, result
    GET /jobs/{job_id}/result   the result alone, once the job is finished
    GET /queue/depth            lag + pending per worker stream

A job is read from Redis first; after its keys expire (``job_ttl_s``) from
``ingestion_jobs`` on the read pool, which has no ``attempt`` or ``nodes``.
"""

from __future__ import annotations

import asyncio
from typing import Any, Literal

from fastapi import APIRouter, HTTPException, status
from pydantic import BaseModel

from app.config import settings
from app.gateway import REDIS_OP_TIMEOUT_S
from app.gateway.backpressure import get_queue_stats
from app.graph.state import TerminalStatus
from app.graph.trace import IngestResponse
from app.queue.jobs import TERMINAL_STATUSES, JobStoreUnavailable, get_job

router = APIRouter()

JobStatus = Literal["PENDING", "RUNNING", "SUCCESS", "FAILED", "CRASHED"]


class JobNode(BaseModel):
    """One node execution.  ``healing`` appears once per retry."""

    node: str
    status: Literal["running", "done", "error"]
    started_at: str
    completed_at: str | None


class JobResponse(BaseModel):
    id: str
    source_id: str
    target_table: str
    status: JobStatus
    terminal_status: TerminalStatus | None
    terminal_reason: str | None
    enqueued_at: str
    started_at: str | None              # of the latest attempt
    completed_at: str | None
    worker_id: str | None
    attempt: int | None                 # from 1; above 1 after DB_UNAVAILABLE
    max_attempts: int                   # CRASHED once this many attempts failed
    current_node: str | None            # only while RUNNING
    nodes: list[JobNode]                # in execution order
    result: dict[str, Any] | None       # same body as /ingest/sync, once finished


class WorkerQueue(BaseModel):
    worker_id: str
    lag: int                            # queued, not yet read
    pending: int                        # read, not yet acknowledged
    depth: int                          # lag + pending
    delayed: int                        # waiting out a DB_UNAVAILABLE retry delay


class QueueDepthResponse(BaseModel):
    depth: int
    delayed: int
    max_queue_depth: int
    workers: list[WorkerQueue]


class _Error(BaseModel):
    detail: str


async def _load(job_id: str) -> dict:
    try:
        job = await get_job(job_id)
    except JobStoreUnavailable as exc:
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE, detail="Job state is unavailable.",
            headers={"Retry-After": "5"},
        ) from exc
    if job is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail=f"Job not found: {job_id}")
    return job


@router.get(
    "/jobs/{job_id}",
    response_model=JobResponse,
    summary="Job status",
    responses={404: {"model": _Error}, 503: {"model": _Error}},
)
async def read_job(job_id: str) -> dict:
    return await _load(job_id)


@router.get(
    "/jobs/{job_id}/result",
    response_model=IngestResponse,
    summary="Job result",
    responses={
        404: {"model": _Error},
        409: {"model": _Error, "description": "The job has not finished yet."},
        503: {"model": _Error},
    },
)
async def read_job_result(job_id: str) -> dict:
    job = await _load(job_id)
    if job["status"] not in TERMINAL_STATUSES or job["result"] is None:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            detail=f"Job {job_id} is {job['status']}; it has no result yet.",
            headers={"Retry-After": "1"},
        )
    return job["result"]


@router.get(
    "/queue/depth",
    response_model=QueueDepthResponse,
    summary="Queue depth",
    responses={503: {"model": _Error}},
)
async def queue_depth() -> dict:
    try:
        workers = await asyncio.wait_for(get_queue_stats(), timeout=REDIS_OP_TIMEOUT_S)
    except Exception as exc:  # noqa: BLE001 — any Redis failure
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE, detail="Queue state is unavailable.",
            headers={"Retry-After": "5"},
        ) from exc
    return {
        "depth": sum(w["depth"] for w in workers),
        "delayed": sum(w["delayed"] for w in workers),
        "max_queue_depth": settings.max_queue_depth,
        "workers": workers,
    }
