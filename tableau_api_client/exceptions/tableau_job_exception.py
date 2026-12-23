"""Raised when a background job does not succeed."""

from __future__ import annotations

from typing import TYPE_CHECKING

from .tableau_exception import TableauException

if TYPE_CHECKING:
    from ..models.ts_api import JobType


class TableauJobException(TableauException):
    """A job that ``wait_for_job`` waited for failed or was cancelled.

    Attributes:
        job: The finished job, including Tableau's status notes.
    """

    def __init__(self, job: JobType) -> None:
        self.job = job
        super().__init__(job)

    @property
    def cancelled(self) -> bool:
        """Whether the job was cancelled rather than failed."""
        return self.job.finish_code == 2

    def __str__(self) -> str:
        notes = self.job.status_notes.status_note if self.job.status_notes else []
        text = "; ".join(note.text for note in notes if note.text)
        outcome = "was cancelled" if self.cancelled else f"failed with finish code {self.job.finish_code}"
        return f"Job {self.job.id} {outcome}" + (f": {text}" if text else "")
