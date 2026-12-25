from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


class Finding(BaseModel):
    model_config = ConfigDict(extra="forbid")

    component: str = Field(min_length=1)
    observation: str = Field(min_length=1)
    severity: Literal["NORMAL", "WARNING", "CRITICAL"]
    metric_value: float | None = None
    threshold: float | None = None


class TriageReport(BaseModel):
    """Strict structured triage output schema shared by deterministic and multimodal paths."""

    model_config = ConfigDict(extra="forbid")

    asset_id: str = Field(min_length=1, max_length=64)
    findings: list[Finding] = Field(min_length=1)
    severity: Literal["NORMAL", "WARNING", "CRITICAL"]
    loto_required: bool
    ot_write_policy: Literal["read_only"] = "read_only"
    confidence: float = Field(ge=0.0, le=1.0)


class FinOpsMetadata(BaseModel):
    model_config = ConfigDict(extra="forbid")

    model: str | None = None
    input_tokens: int = Field(default=0, ge=0)
    output_tokens: int = Field(default=0, ge=0)
    total_tokens: int = Field(default=0, ge=0)
    finops_cost_usd: float = Field(default=0.0, ge=0.0)
    latency_ms: float = Field(default=0.0, ge=0.0)


class ProcessedArtifactReport(BaseModel):
    model_config = ConfigDict(extra="forbid")

    job_id: str
    asset_id: str
    bucket: str
    object_name: str
    generation: str
    content_type: str
    processing_path: Literal["deterministic_prefilter", "multimodal_ai"]
    traceparent: str | None = None
    processed_at_utc: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    finops: FinOpsMetadata
    triage: TriageReport


class TriageSummaryEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_type: Literal["SCADA_TRIAGE_COMPLETED"] = "SCADA_TRIAGE_COMPLETED"
    job_id: str
    asset_id: str
    processing_path: Literal["deterministic_prefilter", "multimodal_ai"]
    severity: Literal["NORMAL", "WARNING", "CRITICAL"]
    loto_required: bool
    ot_write_policy: Literal["read_only"] = "read_only"
    confidence: float = Field(ge=0.0, le=1.0)
    processed_object_uri: str
    finops_cost_usd: float = Field(ge=0.0)
    total_tokens: int = Field(ge=0)
    traceparent: str | None = None
    published_at_utc: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class TelemetryPayload(BaseModel):
    """Structured SCADA JSON telemetry evaluated by the deterministic pre-filter."""

    model_config = ConfigDict(extra="allow")

    asset_id: str = Field(min_length=1, max_length=64)
    bearing_temp_c: float
    vibration_mm_s: float = Field(ge=0.0)
    suction_pressure_bar: float = Field(ge=0.0)
    timestamp: str | None = None


class ObjectFinalizeEvent(BaseModel):
    """GCS OBJECT_FINALIZE notification payload delivered via Pub/Sub."""

    model_config = ConfigDict(extra="ignore")

    bucket: str = Field(min_length=1)
    name: str = Field(min_length=1)
    generation: str = Field(min_length=1)
    contentType: str = Field(default="application/octet-stream")
    size: int = Field(default=0, ge=0)
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("generation", mode="before")
    @classmethod
    def coerce_generation(cls, value: Any) -> str:
        return str(value)

    @property
    def idempotency_key(self) -> tuple[str, str, str]:
        return (self.bucket, self.name, self.generation)

    @property
    def traceparent(self) -> str | None:
        raw = (
            self.metadata.get("traceparent")
            or self.metadata.get("x-goog-meta-traceparent")
            or self.metadata.get("X-Goog-Meta-Traceparent")
        )
        return str(raw).strip() if raw else None

    @property
    def job_id(self) -> str:
        raw = self.metadata.get("job-id") or self.metadata.get("job_id") or self.metadata.get("x-goog-meta-job-id")
        if raw:
            return str(raw).strip()
        return f"job-{self.generation}"

    @property
    def asset_id(self) -> str:
        parts = self.name.split("/")
        if len(parts) >= 3 and parts[0] == "incoming":
            return parts[1]
        return "UNKNOWN-ASSET"
