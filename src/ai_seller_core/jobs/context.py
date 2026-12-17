"""Trusted execution identity inherited by a job task, never supplied in its payload."""

from contextvars import ContextVar
from dataclasses import dataclass


@dataclass(frozen=True)
class JobExecution:
    id: str
    owner: str
    attempt: int


job_execution: ContextVar[JobExecution | None] = ContextVar("job_execution", default=None)
