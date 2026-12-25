from __future__ import annotations

import asyncio
import json

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from pydantic import ValidationError

from ai_worker.config import WorkerSettings
from ai_worker.finops import build_multimodal_finops, build_zero_cost_finops, calculate_cost_usd
from ai_worker.gemini_client import MockGeminiMultimodalClient
from ai_worker.prefilter import DeterministicPreFilter
from ai_worker.schemas import ProcessedArtifactReport, TriageReport, TriageSummaryEvent
from ai_worker.secrets import GeminiApiKeyProvider
from ai_worker.stores import (
    InMemoryEventPublisher,
    InMemoryIdempotencyJobStore,
    InMemoryObjectStore,
    InMemoryPubSubMessage,
    build_lock_doc_id,
)
from ai_worker.worker import ArtifactWorker, DLQQuarantineHandler

BUCKET = "project-05778878-b8ca-4804-b1f-scada-artifacts"
TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
VALID_PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 64
VALID_PDF = b"%PDF-1.7\n1 0 obj <<>> endobj\n%%EOF\n"


class FakeSecretBackend:
    def __init__(self, secret_value: str = "super-secret-gemini-key") -> None:
        self.secret_value = secret_value
        self.calls: list[tuple[str, str]] = []

    def access_latest_secret(self, project_id: str, secret_name: str) -> str:
        self.calls.append((project_id, secret_name))
        return self.secret_value


def make_object_finalize_msg(
    *,
    object_name: str,
    content_type: str,
    generation: str = "1735099200001",
    job_id: str = "job-test-001",
    traceparent: str = TRACEPARENT,
    delivery_attempt: int = 1,
) -> InMemoryPubSubMessage:
    payload = {
        "bucket": BUCKET,
        "name": object_name,
        "generation": generation,
        "contentType": content_type,
        "size": 1024,
        "metadata": {
            "x-goog-meta-traceparent": traceparent,
            "x-goog-meta-job-id": job_id,
        },
    }
    return InMemoryPubSubMessage(
        data=json.dumps(payload).encode("utf-8"),
        attributes={"eventType": "OBJECT_FINALIZE", "bucketId": BUCKET, "objectId": object_name},
        delivery_attempt=delivery_attempt,
    )


def build_test_harness(
    *,
    transient_failures_before_success: int = 0,
    force_invalid_schema: bool = False,
):
    settings = WorkerSettings(worker_mock_mode=True, max_delivery_attempts=5, max_schema_retries=2)
    secret_backend = FakeSecretBackend()
    key_provider = GeminiApiKeyProvider(
        project_id=settings.gcp_project_id,
        secret_name="gemini-api-key",
        mock_mode=False,
        backend=secret_backend,
    )
    key_provider.load_at_startup()

    store = InMemoryIdempotencyJobStore()
    storage = InMemoryObjectStore()
    publisher = InMemoryEventPublisher()
    prefilter = DeterministicPreFilter(settings)
    gemini = MockGeminiMultimodalClient(
        key_provider=key_provider,
        model=settings.gemini_model,
        max_schema_retries=settings.max_schema_retries,
        transient_failures_before_success=transient_failures_before_success,
        force_invalid_schema=force_invalid_schema,
    )

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = provider.get_tracer("test.scada.worker")

    dlq_queue: list[InMemoryPubSubMessage] = []
    worker = ArtifactWorker(
        settings=settings,
        store=store,
        storage=storage,
        publisher=publisher,
        prefilter=prefilter,
        multimodal_client=gemini,
        tracer=tracer,
        dlq_sink=dlq_queue.append,
    )
    dlq_handler = DLQQuarantineHandler(store=store, storage=storage, tracer=tracer)
    return {
        "settings": settings,
        "secret_backend": secret_backend,
        "key_provider": key_provider,
        "store": store,
        "storage": storage,
        "publisher": publisher,
        "gemini": gemini,
        "exporter": exporter,
        "worker": worker,
        "dlq_handler": dlq_handler,
        "dlq_queue": dlq_queue,
    }


# (a) Deterministic JSON pre-filter bypassing Gemini ($0.00 cost, <5ms)
def test_deterministic_json_prefilter_bypasses_gemini_at_zero_cost() -> None:
    h = build_test_harness()
    object_name = "incoming/PUMP-042/telemetry.json"
    telemetry = {
        "asset_id": "PUMP-042",
        "bearing_temp_c": 94.6,
        "vibration_mm_s": 7.8,
        "suction_pressure_bar": 0.65,
        "timestamp": "2026-12-25T03:00:00Z",
    }
    h["storage"].put_bytes(BUCKET, object_name, json.dumps(telemetry).encode("utf-8"))
    msg = make_object_finalize_msg(
        object_name=object_name,
        content_type="application/json",
        job_id="job-json-001",
    )

    outcome = asyncio.run(h["worker"].process_message(msg))

    assert msg.acked is True
    assert msg.nacked is False
    assert outcome.status == "COMPLETED"
    assert outcome.processing_path == "deterministic_prefilter"
    assert outcome.total_tokens == 0
    assert outcome.finops_cost_usd == 0.0
    assert h["gemini"].call_count == 0

    job = h["store"].jobs["job-json-001"]
    assert job["status"] == "COMPLETED"
    assert job["processing_path"] == "deterministic_prefilter"
    assert job["finops"]["finops_cost_usd"] == 0.0
    assert job["finops"]["latency_ms"] < 5.0
    assert job["ot_write_policy"] == "read_only"

    processed_key = (BUCKET, "processed/PUMP-042/telemetry.triage.json")
    assert processed_key in h["storage"].objects
    report = ProcessedArtifactReport.model_validate_json(h["storage"].objects[processed_key].decode("utf-8"))
    assert report.triage.severity == "CRITICAL"
    assert report.triage.loto_required is True
    assert report.triage.ot_write_policy == "read_only"
    assert len(report.triage.findings) == 3

    assert len(h["publisher"].events) == 1
    pub_evt = h["publisher"].events[0]
    assert pub_evt.topic_id == "scada-triage-completed"
    assert pub_evt.ordering_key == "PUMP-042"
    summary = TriageSummaryEvent.model_validate_json(pub_evt.payload_json)
    assert summary.processing_path == "deterministic_prefilter"
    assert summary.finops_cost_usd == 0.0


# (b) Multimodal Pydantic schema validation + OTel traceparent linking
def test_multimodal_pydantic_schema_validation_and_otel_trace_link() -> None:
    h = build_test_harness()
    object_name = "incoming/PUMP-088/thermal-hotspot.png"
    h["storage"].put_bytes(BUCKET, object_name, VALID_PNG)
    msg = make_object_finalize_msg(
        object_name=object_name,
        content_type="image/png",
        job_id="job-png-001",
        traceparent=TRACEPARENT,
    )

    outcome = asyncio.run(h["worker"].process_message(msg))

    assert msg.acked is True
    assert outcome.status == "COMPLETED"
    assert outcome.processing_path == "multimodal_ai"
    assert h["gemini"].call_count == 1
    assert outcome.total_tokens == 1425
    assert outcome.finops_cost_usd > 0.0

    processed_key = (BUCKET, "processed/PUMP-088/thermal-hotspot.triage.json")
    report = ProcessedArtifactReport.model_validate_json(h["storage"].objects[processed_key].decode("utf-8"))
    assert report.triage.asset_id == "PUMP-088"
    assert report.triage.severity == "CRITICAL"
    assert report.triage.loto_required is True
    assert report.triage.ot_write_policy == "read_only"
    assert 0.0 <= report.triage.confidence <= 1.0

    # Verify OpenTelemetry async span link to x-goog-meta-traceparent
    spans = h["exporter"].get_finished_spans()
    assert len(spans) == 1
    assert len(spans[0].links) == 1
    linked_ctx = spans[0].links[0].context
    assert f"{linked_ctx.trace_id:032x}" == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert f"{linked_ctx.span_id:016x}" == "00f067aa0ba902b7"

    # Strict schema rejects non-read_only OT write policy or out-of-range confidence
    with pytest.raises(ValidationError):
        TriageReport.model_validate(
            {
                "asset_id": "PUMP-088",
                "findings": [{"component": "seal", "observation": "leak", "severity": "CRITICAL"}],
                "severity": "CRITICAL",
                "loto_required": True,
                "ot_write_policy": "read_write",
                "confidence": 0.9,
            }
        )


# (c) Secret Manager startup caching
def test_secret_manager_loads_once_at_startup_and_caches_in_memory() -> None:
    backend = FakeSecretBackend("cached-gemini-api-key-v1")
    provider = GeminiApiKeyProvider(
        project_id="project-05778878-b8ca-4804-b1f",
        secret_name="gemini-api-key",
        mock_mode=False,
        backend=backend,
    )

    k1 = provider.load_at_startup()
    k2 = provider.get_api_key()
    k3 = provider.get_api_key()

    assert k1 == k2 == k3 == "cached-gemini-api-key-v1"
    assert provider.fetch_count == 1
    assert len(backend.calls) == 1
    assert backend.calls[0] == ("project-05778878-b8ca-4804-b1f", "gemini-api-key")

    # Offline mock fallback works without GCP backend
    mock_provider = GeminiApiKeyProvider(
        project_id="project-05778878-b8ca-4804-b1f",
        mock_mode=True,
        mock_key="offline-ci-key",
    )
    assert mock_provider.load_at_startup() == "offline-ci-key"
    assert mock_provider.get_api_key() == "offline-ci-key"
    assert mock_provider.fetch_count == 1


# (d) Firestore idempotency duplicate skip ($0.00 cost, 0 Gemini calls)
def test_firestore_idempotency_skips_duplicate_pubsub_delivery_at_zero_cost() -> None:
    h = build_test_harness()
    object_name = "incoming/COMP-201/report.pdf"
    h["storage"].put_bytes(BUCKET, object_name, VALID_PDF)

    msg1 = make_object_finalize_msg(
        object_name=object_name,
        content_type="application/pdf",
        generation="999000111",
        job_id="job-pdf-1",
    )
    out1 = asyncio.run(h["worker"].process_message(msg1))
    assert out1.status == "COMPLETED"
    assert h["gemini"].call_count == 1

    # Duplicate delivery with identical (bucket, object_name, generation)
    msg2 = make_object_finalize_msg(
        object_name=object_name,
        content_type="application/pdf",
        generation="999000111",
        job_id="job-pdf-1",
    )
    out2 = asyncio.run(h["worker"].process_message(msg2))
    assert msg2.acked is True
    assert msg2.nacked is False
    assert out2.status == "DUPLICATE_SKIPPED"
    assert out2.finops_cost_usd == 0.0
    assert out2.total_tokens == 0
    assert h["gemini"].call_count == 1  # Strictly NO second Gemini call

    # New object generation processes normally
    msg3 = make_object_finalize_msg(
        object_name=object_name,
        content_type="application/pdf",
        generation="999000222",
        job_id="job-pdf-2",
    )
    out3 = asyncio.run(h["worker"].process_message(msg3))
    assert out3.status == "COMPLETED"
    assert h["gemini"].call_count == 2


# (e) Transient nack backoff vs poison-pill DLQ quarantine after max_delivery_attempts=5
def test_transient_429_nacks_then_recovers_on_retry() -> None:
    h = build_test_harness(transient_failures_before_success=1)
    object_name = "incoming/PUMP-300/photo.png"
    h["storage"].put_bytes(BUCKET, object_name, VALID_PNG)

    attempt1 = make_object_finalize_msg(
        object_name=object_name,
        content_type="image/png",
        generation="5551001",
        job_id="job-retry-1",
        delivery_attempt=1,
    )
    out1 = asyncio.run(h["worker"].process_message(attempt1))
    assert attempt1.nacked is True
    assert attempt1.acked is False
    assert out1.status == "NACKED_TRANSIENT"
    assert len(h["dlq_queue"]) == 0

    attempt2 = make_object_finalize_msg(
        object_name=object_name,
        content_type="image/png",
        generation="5551001",
        job_id="job-retry-1",
        delivery_attempt=2,
    )
    out2 = asyncio.run(h["worker"].process_message(attempt2))
    assert attempt2.acked is True
    assert out2.status == "COMPLETED"
    assert out2.processing_path == "multimodal_ai"


@pytest.mark.parametrize(
    "object_name,content_type,payload,force_invalid_schema",
    [
        ("incoming/PUMP-404/corrupt.pdf", "application/pdf", b"NOT-A-REAL-PDF", False),
        ("incoming/PUMP-405/malware.exe", "application/x-msdownload", b"MZ\x90\x00", False),
        ("incoming/PUMP-406/bad-schema.png", "image/png", VALID_PNG, True),
    ],
)
def test_poison_pill_routes_to_dlq_after_5_attempts_and_quarantines(
    object_name: str,
    content_type: str,
    payload: bytes,
    force_invalid_schema: bool,
) -> None:
    h = build_test_harness(force_invalid_schema=force_invalid_schema)
    h["storage"].put_bytes(BUCKET, object_name, payload)
    job_id = f"job-poison-{object_name.split('/')[-1]}"

    for attempt in range(1, 6):
        msg = make_object_finalize_msg(
            object_name=object_name,
            content_type=content_type,
            generation="777001",
            job_id=job_id,
            delivery_attempt=attempt,
        )
        outcome = asyncio.run(h["worker"].process_message(msg))
        assert msg.nacked is True
        if attempt < 5:
            assert outcome.status == "NACKED_POISON_PILL"
            assert len(h["dlq_queue"]) == 0
        else:
            assert outcome.status == "ROUTED_TO_DLQ"
            assert len(h["dlq_queue"]) == 1

    # DLQ quarantine handler copies bad object to quarantine/ and marks Firestore QUARANTINED
    dlq_msg = h["dlq_queue"][0]
    q_outcome = asyncio.run(h["dlq_handler"].handle_dlq_message(dlq_msg))
    assert dlq_msg.acked is True
    assert q_outcome.status == "QUARANTINED"
    assert q_outcome.quarantine_uri is not None
    assert "/quarantine/" in q_outcome.quarantine_uri

    asset_id = object_name.split("/")[1]
    filename = object_name.split("/")[-1]
    assert (BUCKET, f"quarantine/{asset_id}/{filename}") in h["storage"].objects

    lock_id = build_lock_doc_id(BUCKET, object_name, "777001")
    assert h["store"].locks[lock_id]["status"] == "QUARANTINED"
    assert h["store"].jobs[job_id]["status"] == "QUARANTINED"


# (f) FinOps token cost math
def test_finops_token_cost_math() -> None:
    # gemini-3.5-flash-lite: $0.075 / 1M input, $0.30 / 1M output
    cost = calculate_cost_usd("gemini-3.5-flash-lite", input_tokens=1_000_000, output_tokens=1_000_000)
    assert cost == pytest.approx(0.375, abs=1e-8)

    meta = build_multimodal_finops("gemini-3.5-flash-lite", input_tokens=1240, output_tokens=185, latency_ms=215.4)
    assert meta.total_tokens == 1425
    expected = (1240 / 1_000_000) * 0.075 + (185 / 1_000_000) * 0.30
    assert meta.finops_cost_usd == pytest.approx(expected, abs=1e-8)

    zero = build_zero_cost_finops(latency_ms=0.42)
    assert zero.total_tokens == 0
    assert zero.finops_cost_usd == 0.0

    with pytest.raises(ValueError):
        calculate_cost_usd("gemini-3.5-flash-lite", input_tokens=-1, output_tokens=10)
