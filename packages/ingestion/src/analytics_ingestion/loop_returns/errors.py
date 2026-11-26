"""Sanitized Loop Returns errors: messages never contain keys, payloads or URLs."""

from __future__ import annotations


class LoopIngestionError(RuntimeError):
    """Base class for Loop Returns ingestion failures."""


class ContractError(LoopIngestionError):
    """A returned value violates the header contract."""
