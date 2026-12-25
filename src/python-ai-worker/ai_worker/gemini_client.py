from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import Protocol

from pydantic import ValidationError

from ai_worker.errors import PoisonPillError, TransientProcessingError
from ai_worker.finops import build_multimodal_finops
from ai_worker.schemas import FinOpsMetadata, TriageReport
from ai_worker.secrets import GeminiApiKeyProvider

SUPPORTED_MULTIMODAL_MIMES = frozenset({"image/png", "image/jpeg", "application/pdf"})


def validate_multimodal_binary(content_type: str, raw_bytes: bytes) -> None:
    """Reject corrupt binary files before spending Gemini tokens."""
    if not raw_bytes:
        raise PoisonPillError(f"Empty payload for {content_type}.")

    if content_type == "application/pdf":
        if not raw_bytes.startswith(b"%PDF-") or b"%%EOF" not in raw_bytes:
            raise PoisonPillError("Corrupt PDF payload: missing %PDF- header or %%EOF trailer.")
    elif content_type == "image/png":
        if not raw_bytes.startswith(b"\x89PNG\r\n\x1a\n"):
            raise PoisonPillError("Corrupt PNG payload: invalid PNG signature.")
    elif content_type == "image/jpeg":
        if not raw_bytes.startswith(b"\xff\xd8\xff"):
            raise PoisonPillError("Corrupt JPEG payload: invalid JPEG SOI marker.")
    else:
        raise PoisonPillError(f"Unsupported multimodal MIME type: {content_type}")


@dataclass(frozen=True)
class RawGeminiResponse:
    raw_json: str
    input_tokens: int
    output_tokens: int


class MultimodalAnalyzer(Protocol):
    async def analyze(
        self,
        asset_id: str,
        object_name: str,
        content_type: str,
        raw_bytes: bytes,
    ) -> tuple[TriageReport, FinOpsMetadata]: ...


class GeminiMultimodalClient:
    """
    Multimodal Gemini client (`gemini-3.5-flash-lite`) enforcing strict Pydantic JSON Schema
    validation, Secret Manager startup caching, and FinOps token metering.
    """

    def __init__(
        self,
        key_provider: GeminiApiKeyProvider,
        model: str = "gemini-3.5-flash-lite",
        max_schema_retries: int = 2,
    ) -> None:
        self._key_provider = key_provider
        self._model = model
        self._max_schema_retries = max_schema_retries
        self.call_count: int = 0

    async def _invoke_model(
        self,
        asset_id: str,
        object_name: str,
        content_type: str,
        raw_bytes: bytes,
    ) -> RawGeminiResponse:
        from google import genai
        from google.genai import types

        api_key = self._key_provider.get_api_key()
        client = genai.Client(api_key=api_key)

        prompt = (
            "You are an industrial OT reliability triage assistant operating under strict "
            "ot_write_policy='read_only'. Analyze the attached SCADA inspection artifact for "
            f"asset_id='{asset_id}' (object='{object_name}') and return a strict JSON object "
            "matching the TriageReport schema. Never propose automated PLC/SCADA writes."
        )

        try:
            response = client.models.generate_content(
                model=self._model,
                contents=[
                    types.Part.from_bytes(data=raw_bytes, mime_type=content_type),
                    prompt,
                ],
                config=types.GenerateContentConfig(
                    response_mime_type="application/json",
                    response_json_schema=TriageReport.model_json_schema(),
                    temperature=0.0,
                ),
            )
        except Exception as exc:
            msg = str(exc).lower()
            if any(token in msg for token in ("429", "resource_exhausted", "timeout", "503", "unavailable")):
                raise TransientProcessingError(f"Transient Gemini API failure: {exc}") from exc
            raise PoisonPillError(f"Non-retryable Gemini API error: {exc}") from exc

        usage = getattr(response, "usage_metadata", None)
        input_tokens = int(getattr(usage, "prompt_token_count", 0) or 0)
        output_tokens = int(getattr(usage, "candidates_token_count", 0) or 0)
        return RawGeminiResponse(
            raw_json=response.text or "",
            input_tokens=input_tokens,
            output_tokens=output_tokens,
        )

    async def analyze(
        self,
        asset_id: str,
        object_name: str,
        content_type: str,
        raw_bytes: bytes,
    ) -> tuple[TriageReport, FinOpsMetadata]:
        validate_multimodal_binary(content_type, raw_bytes)

        start = time.perf_counter()
        last_validation_error: Exception | None = None
        total_in = 0
        total_out = 0

        for _ in range(self._max_schema_retries + 1):
            self.call_count += 1
            raw_resp = await self._invoke_model(asset_id, object_name, content_type, raw_bytes)
            total_in += raw_resp.input_tokens
            total_out += raw_resp.output_tokens

            try:
                report = TriageReport.model_validate_json(raw_resp.raw_json)
                elapsed_ms = (time.perf_counter() - start) * 1000.0
                finops = build_multimodal_finops(
                    model=self._model,
                    input_tokens=total_in,
                    output_tokens=total_out,
                    latency_ms=elapsed_ms,
                )
                return report, finops
            except ValidationError as exc:
                last_validation_error = exc

        raise PoisonPillError(
            f"Gemini output failed strict TriageReport schema validation after "
            f"{self._max_schema_retries + 1} attempts: {last_validation_error}"
        )


class MockGeminiMultimodalClient(GeminiMultimodalClient):
    """
    Offline mock multimodal Gemini client that executes the exact same binary validation,
    Secret Manager key lookup, strict Pydantic schema validation, and FinOps token metering.
    """

    def __init__(
        self,
        key_provider: GeminiApiKeyProvider,
        model: str = "gemini-3.5-flash-lite",
        max_schema_retries: int = 2,
        transient_failures_before_success: int = 0,
        force_invalid_schema: bool = False,
    ) -> None:
        super().__init__(
            key_provider=key_provider,
            model=model,
            max_schema_retries=max_schema_retries,
        )
        self._remaining_transient_failures = transient_failures_before_success
        self._force_invalid_schema = force_invalid_schema

    async def _invoke_model(
        self,
        asset_id: str,
        object_name: str,
        content_type: str,
        raw_bytes: bytes,
    ) -> RawGeminiResponse:
        # Ensures cached key from Secret Manager startup load is exercised
        api_key = self._key_provider.get_api_key()
        if not api_key:
            raise TransientProcessingError("Missing cached Gemini API key.")

        if self._remaining_transient_failures > 0:
            self._remaining_transient_failures -= 1
            raise TransientProcessingError("HTTP 429 Too Many Requests from Gemini API (simulated).")

        if self._force_invalid_schema:
            return RawGeminiResponse(
                raw_json=json.dumps(
                    {
                        "asset_id": asset_id,
                        "findings": [],
                        "severity": "EXPLODING",
                        "loto_required": "maybe",
                        "ot_write_policy": "read_write",
                        "confidence": 2.5,
                    }
                ),
                input_tokens=850,
                output_tokens=120,
            )

        lower_name = object_name.lower()
        is_critical = any(k in lower_name for k in ("hotspot", "leak", "crack", "critical", "thermal"))

        if content_type == "application/pdf":
            observation = (
                "PDF inspection report notes elevated bearing cage wear and lubrication degradation."
                if is_critical
                else "PDF maintenance inspection report confirms mechanical integrity within acceptable limits."
            )
            component = "inspection_report"
            input_tokens = 1850
            output_tokens = 240
        else:
            observation = (
                "Thermal/visual inspection photo shows localized bearing housing hotspot (>92C) and oil seepage."
                if is_critical
                else "Visual inspection photo shows clean seal housing with no visible corrosion or leakage."
            )
            component = "bearing_housing_visual"
            input_tokens = 1240
            output_tokens = 185

        payload = {
            "asset_id": asset_id,
            "findings": [
                {
                    "component": component,
                    "observation": observation,
                    "severity": "CRITICAL" if is_critical else "NORMAL",
                    "metric_value": 92.4 if is_critical else None,
                    "threshold": 90.0 if is_critical else None,
                }
            ],
            "severity": "CRITICAL" if is_critical else "NORMAL",
            "loto_required": is_critical,
            "ot_write_policy": "read_only",
            "confidence": 0.94 if is_critical else 0.96,
        }

        return RawGeminiResponse(
            raw_json=json.dumps(payload),
            input_tokens=input_tokens,
            output_tokens=output_tokens,
        )
