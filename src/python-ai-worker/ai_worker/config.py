from __future__ import annotations

from pydantic_settings import BaseSettings, SettingsConfigDict


class WorkerSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="", extra="ignore")

    gcp_project_id: str = "project-05778878-b8ca-4804-b1f"
    gcp_region: str = "us-central1"
    artifacts_bucket: str = "project-05778878-b8ca-4804-b1f-scada-artifacts"

    pubsub_subscription_id: str = "scada-artifacts-worker-sub"
    pubsub_dlq_subscription_id: str = "scada-artifacts-dlq-sub"
    pubsub_triage_topic_id: str = "scada-triage-completed"

    gemini_model: str = "gemini-3.5-flash-lite"
    gemini_secret_name: str = "gemini-api-key"
    gemini_api_key_mock: str | None = None

    worker_mock_mode: bool = True
    max_delivery_attempts: int = 5
    max_schema_retries: int = 2

    # Deterministic SCADA threshold policy (ISO 20816 / pump safety bounds)
    bearing_temp_warning_c: float = 75.0
    bearing_temp_critical_c: float = 90.0
    vibration_warning_mm_s: float = 4.5
    vibration_critical_mm_s: float = 7.1
    suction_pressure_warning_bar: float = 1.5
    suction_pressure_critical_bar: float = 0.8
