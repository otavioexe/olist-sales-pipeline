"""Typed pipeline errors. A BlockingError aborts the run before silver/gold change (R11)."""

from __future__ import annotations


class PipelineError(Exception):
    """Base class for expected, well-described pipeline failures."""


class BlockingError(PipelineError):
    """A file/delivery-level problem: the run fails and silver/gold stay untouched."""

    def __init__(self, check: str, message: str, entity: str | None = None) -> None:
        super().__init__(message)
        self.check = check
        self.entity = entity
        self.message = message


class ConcurrentRunError(PipelineError):
    """Another pipeline run holds the database lock."""
