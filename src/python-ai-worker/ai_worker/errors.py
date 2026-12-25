from __future__ import annotations


class TransientProcessingError(Exception):
    """Retryable infrastructure/rate-limit error (e.g., HTTP 429, 503, network timeout)."""


class PoisonPillError(Exception):
    """Non-recoverable artifact error (corrupt PDF, unsupported MIME, repeated schema failure)."""
