from __future__ import annotations

import json
import time

from pydantic import ValidationError

from ai_worker.config import WorkerSettings
from ai_worker.errors import PoisonPillError
from ai_worker.finops import build_zero_cost_finops
from ai_worker.schemas import Finding, FinOpsMetadata, TelemetryPayload, TriageReport


class DeterministicPreFilter:
    """
    Classic deterministic SCADA threshold evaluator ("Deterministic Sandwich" bypass layer).
    Evaluates structured application/json telemetry with 0 Gemini calls, $0.00 cost, and <5ms latency.
    """

    def __init__(self, settings: WorkerSettings | None = None) -> None:
        self._settings = settings or WorkerSettings()

    def evaluate(self, raw_bytes: bytes, fallback_asset_id: str) -> tuple[TriageReport, FinOpsMetadata]:
        start = time.perf_counter()
        try:
            decoded = json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise PoisonPillError(f"Malformed JSON telemetry payload: {exc}") from exc

        if not isinstance(decoded, dict):
            raise PoisonPillError("SCADA telemetry JSON payload must be an object.")

        if "asset_id" not in decoded and fallback_asset_id != "UNKNOWN-ASSET":
            decoded["asset_id"] = fallback_asset_id

        try:
            telemetry = TelemetryPayload.model_validate(decoded)
        except ValidationError as exc:
            raise PoisonPillError(f"Telemetry schema validation failed: {exc}") from exc

        findings: list[Finding] = []
        severities: list[str] = ["NORMAL"]
        loto_required = False

        # 1. Bearing temperature (°C)
        if telemetry.bearing_temp_c >= self._settings.bearing_temp_critical_c:
            severities.append("CRITICAL")
            loto_required = True
            findings.append(
                Finding(
                    component="bearing_temperature",
                    observation=(
                        f"Bearing temperature {telemetry.bearing_temp_c:.1f}C exceeds "
                        f"CRITICAL threshold ({self._settings.bearing_temp_critical_c:.1f}C)."
                    ),
                    severity="CRITICAL",
                    metric_value=telemetry.bearing_temp_c,
                    threshold=self._settings.bearing_temp_critical_c,
                )
            )
        elif telemetry.bearing_temp_c >= self._settings.bearing_temp_warning_c:
            severities.append("WARNING")
            findings.append(
                Finding(
                    component="bearing_temperature",
                    observation=(
                        f"Bearing temperature {telemetry.bearing_temp_c:.1f}C exceeds "
                        f"WARNING threshold ({self._settings.bearing_temp_warning_c:.1f}C)."
                    ),
                    severity="WARNING",
                    metric_value=telemetry.bearing_temp_c,
                    threshold=self._settings.bearing_temp_warning_c,
                )
            )

        # 2. Vibration velocity RMS (mm/s)
        if telemetry.vibration_mm_s >= self._settings.vibration_critical_mm_s:
            severities.append("CRITICAL")
            loto_required = True
            findings.append(
                Finding(
                    component="vibration",
                    observation=(
                        f"Vibration {telemetry.vibration_mm_s:.2f} mm/s exceeds "
                        f"CRITICAL threshold ({self._settings.vibration_critical_mm_s:.2f} mm/s)."
                    ),
                    severity="CRITICAL",
                    metric_value=telemetry.vibration_mm_s,
                    threshold=self._settings.vibration_critical_mm_s,
                )
            )
        elif telemetry.vibration_mm_s >= self._settings.vibration_warning_mm_s:
            severities.append("WARNING")
            findings.append(
                Finding(
                    component="vibration",
                    observation=(
                        f"Vibration {telemetry.vibration_mm_s:.2f} mm/s exceeds "
                        f"WARNING threshold ({self._settings.vibration_warning_mm_s:.2f} mm/s)."
                    ),
                    severity="WARNING",
                    metric_value=telemetry.vibration_mm_s,
                    threshold=self._settings.vibration_warning_mm_s,
                )
            )

        # 3. Suction pressure (bar) - low pressure indicates cavitation risk
        if telemetry.suction_pressure_bar <= self._settings.suction_pressure_critical_bar:
            severities.append("CRITICAL")
            loto_required = True
            findings.append(
                Finding(
                    component="suction_pressure",
                    observation=(
                        f"Suction pressure {telemetry.suction_pressure_bar:.2f} bar dropped below "
                        f"CRITICAL cavitation threshold ({self._settings.suction_pressure_critical_bar:.2f} bar)."
                    ),
                    severity="CRITICAL",
                    metric_value=telemetry.suction_pressure_bar,
                    threshold=self._settings.suction_pressure_critical_bar,
                )
            )
        elif telemetry.suction_pressure_bar <= self._settings.suction_pressure_warning_bar:
            severities.append("WARNING")
            findings.append(
                Finding(
                    component="suction_pressure",
                    observation=(
                        f"Suction pressure {telemetry.suction_pressure_bar:.2f} bar dropped below "
                        f"WARNING threshold ({self._settings.suction_pressure_warning_bar:.2f} bar)."
                    ),
                    severity="WARNING",
                    metric_value=telemetry.suction_pressure_bar,
                    threshold=self._settings.suction_pressure_warning_bar,
                )
            )

        if not findings:
            findings.append(
                Finding(
                    component="scada_telemetry",
                    observation=(
                        f"All monitored telemetry within nominal bounds "
                        f"(bearing_temp_c={telemetry.bearing_temp_c:.1f}, "
                        f"vibration_mm_s={telemetry.vibration_mm_s:.2f}, "
                        f"suction_pressure_bar={telemetry.suction_pressure_bar:.2f})."
                    ),
                    severity="NORMAL",
                )
            )

        overall_severity = (
            "CRITICAL"
            if "CRITICAL" in severities
            else "WARNING"
            if "WARNING" in severities
            else "NORMAL"
        )

        report = TriageReport(
            asset_id=telemetry.asset_id,
            findings=findings,
            severity=overall_severity,
            loto_required=loto_required,
            ot_write_policy="read_only",
            confidence=1.0,
        )
        elapsed_ms = (time.perf_counter() - start) * 1000.0
        return report, build_zero_cost_finops(elapsed_ms)
