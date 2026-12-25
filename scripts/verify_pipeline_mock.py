#!/usr/bin/env python3
"""
Offline 4-Drill Pipeline Verifier for gcp-eventdriven-ai-doc-pipeline.

Runs all 4 end-to-end architectural drills completely offline (zero cloud cost, zero API keys):
  Drill 1: Deterministic JSON Pre-Filter (bypasses Gemini, 0 tokens, $0.00, <5ms)
  Drill 2: Multimodal AI Path (PNG + PDF -> Gemini 3.5 Flash Lite, strict Pydantic, FinOps, OTel trace link)
  Drill 3: Idempotency Lock Duplicate Skip (same bucket/object/generation -> 0 Gemini calls, $0.00)
  Drill 4: Resilience (Transient 429 nack recovery + Poison-Pill corrupt PDF -> DLQ after 5 attempts -> quarantine/)
"""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "python-ai-worker"))

from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from ai_worker.config import WorkerSettings
from ai_worker.gemini_client import MockGeminiMultimodalClient
from ai_worker.prefilter import DeterministicPreFilter
from ai_worker.schemas import ProcessedArtifactReport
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
TRACEPARENT = "00-7d8f9e1a2b3c4d5e6f708192a3b4c5d6-1122334455667788-01"
VALID_PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 128
VALID_PDF = b"%PDF-1.7\n1 0 obj << /Type /Catalog >> endobj\n%%EOF\n"
CORRUPT_PDF = b"CORRUPTED-NOT-A-PDF-BYTES"


def make_msg(
    *,
    object_name: str,
    content_type: str,
    generation: str,
    job_id: str,
    delivery_attempt: int = 1,
) -> InMemoryPubSubMessage:
    payload = {
        "bucket": BUCKET,
        "name": object_name,
        "generation": generation,
        "contentType": content_type,
        "size": 2048,
        "metadata": {
            "x-goog-meta-traceparent": TRACEPARENT,
            "x-goog-meta-job-id": job_id,
        },
    }
    return InMemoryPubSubMessage(
        data=json.dumps(payload).encode("utf-8"),
        attributes={"eventType": "OBJECT_FINALIZE", "bucketId": BUCKET, "objectId": object_name},
        delivery_attempt=delivery_attempt,
    )


async def run_all_drills() -> int:
    settings = WorkerSettings(worker_mock_mode=True, max_delivery_attempts=5)
    key_provider = GeminiApiKeyProvider(
        project_id=settings.gcp_project_id,
        secret_name="gemini-api-key",
        mock_mode=True,
        mock_key="offline-drill-cached-key",
    )
    key_provider.load_at_startup()

    store = InMemoryIdempotencyJobStore()
    storage = InMemoryObjectStore()
    publisher = InMemoryEventPublisher()
    prefilter = DeterministicPreFilter(settings)
    gemini = MockGeminiMultimodalClient(key_provider=key_provider, model=settings.gemini_model)

    exporter = InMemorySpanExporter()
    tracer_provider = TracerProvider()
    tracer_provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = tracer_provider.get_tracer("scada.offline.verifier")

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

    print("=== Event-Driven Multimodal AI Pipeline: Offline 4-Drill Verifier ===")
    print(f"Secret startup cache verified: secret={settings.gemini_secret_name}, fetch_count={key_provider.fetch_count}\n")

    # -------------------------------------------------------------------------
    # DRILL 1: Deterministic JSON Pre-Filter (bypasses Gemini, $0.00, <5ms)
    # -------------------------------------------------------------------------
    json_obj = "incoming/PUMP-042/scada-telemetry.json"
    storage.put_bytes(
        BUCKET,
        json_obj,
        json.dumps(
            {
                "asset_id": "PUMP-042",
                "bearing_temp_c": 93.2,
                "vibration_mm_s": 5.2,
                "suction_pressure_bar": 1.1,
                "timestamp": "2026-12-25T03:30:00Z",
            }
        ).encode("utf-8"),
    )
    m1 = make_msg(object_name=json_obj, content_type="application/json", generation="1001", job_id="drill-1-json")
    o1 = await worker.process_message(m1)
    j1 = store.jobs["drill-1-json"]

    assert m1.acked and o1.status == "COMPLETED"
    assert o1.processing_path == "deterministic_prefilter"
    assert o1.total_tokens == 0 and o1.finops_cost_usd == 0.0
    assert gemini.call_count == 0
    assert j1["finops"]["latency_ms"] < 5.0
    assert j1["ot_write_policy"] == "read_only"
    assert publisher.events[-1].ordering_key == "PUMP-042"
    print(
        f"[PASS] Drill 1 (Deterministic JSON Pre-Filter): path={o1.processing_path}, "
        f"severity={j1['severity']}, loto={j1['loto_required']}, gemini_calls={gemini.call_count}, "
        f"tokens=0, cost=$0.00, latency={j1['finops']['latency_ms']:.3f}ms"
    )

    # -------------------------------------------------------------------------
    # DRILL 2: Multimodal AI Path (PNG + PDF -> Gemini 3.5 Flash Lite + OTel Link)
    # -------------------------------------------------------------------------
    png_obj = "incoming/PUMP-088/thermal-hotspot.png"
    storage.put_bytes(BUCKET, png_obj, VALID_PNG)
    m2 = make_msg(object_name=png_obj, content_type="image/png", generation="2001", job_id="drill-2-png")
    o2 = await worker.process_message(m2)

    pdf_obj = "incoming/COMP-101/inspection-report.pdf"
    storage.put_bytes(BUCKET, pdf_obj, VALID_PDF)
    m2b = make_msg(object_name=pdf_obj, content_type="application/pdf", generation="2002", job_id="drill-2-pdf")
    o2b = await worker.process_message(m2b)

    assert m2.acked and m2b.acked
    assert o2.processing_path == "multimodal_ai" and o2b.processing_path == "multimodal_ai"
    assert gemini.call_count == 2
    assert key_provider.fetch_count == 1  # Still only 1 Secret Manager load!
    assert o2.finops_cost_usd > 0.0 and o2b.finops_cost_usd > 0.0

    png_report = ProcessedArtifactReport.model_validate_json(
        storage.objects[(BUCKET, "processed/PUMP-088/thermal-hotspot.triage.json")].decode("utf-8")
    )
    assert png_report.triage.ot_write_policy == "read_only"
    assert png_report.triage.loto_required is True

    spans = exporter.get_finished_spans()
    linked_trace_ids = {
        f"{link.context.trace_id:032x}" for span in spans for link in span.links
    }
    assert "7d8f9e1a2b3c4d5e6f708192a3b4c5d6" in linked_trace_ids
    print(
        f"[PASS] Drill 2 (Multimodal AI + OTel Trace Link): png_tokens={o2.total_tokens} "
        f"(${o2.finops_cost_usd:.6f}), pdf_tokens={o2b.total_tokens} (${o2b.finops_cost_usd:.6f}), "
        f"secret_fetches={key_provider.fetch_count}, otel_linked=True, ot_write_policy=read_only"
    )

    # -------------------------------------------------------------------------
    # DRILL 3: Idempotency Lock Duplicate Skip (0 Gemini calls, $0.00 cost)
    # -------------------------------------------------------------------------
    calls_before_dup = gemini.call_count
    m3_dup = make_msg(object_name=png_obj, content_type="image/png", generation="2001", job_id="drill-2-png")
    o3 = await worker.process_message(m3_dup)

    assert m3_dup.acked and not m3_dup.nacked
    assert o3.status == "DUPLICATE_SKIPPED"
    assert o3.total_tokens == 0 and o3.finops_cost_usd == 0.0
    assert gemini.call_count == calls_before_dup
    print(
        f"[PASS] Drill 3 (Firestore Idempotency Duplicate Skip): status={o3.status}, "
        f"additional_gemini_calls={gemini.call_count - calls_before_dup}, cost=$0.00"
    )

    # -------------------------------------------------------------------------
    # DRILL 4: Transient 429 Nack Backoff + Poison-Pill DLQ Quarantine (5 attempts)
    # -------------------------------------------------------------------------
    # 4a) Transient HTTP 429 recovers cleanly on retry
    transient_gemini = MockGeminiMultimodalClient(
        key_provider=key_provider,
        model=settings.gemini_model,
        transient_failures_before_success=1,
    )
    transient_worker = ArtifactWorker(
        settings=settings,
        store=store,
        storage=storage,
        publisher=publisher,
        prefilter=prefilter,
        multimodal_client=transient_gemini,
        tracer=tracer,
        dlq_sink=dlq_queue.append,
    )
    retry_obj = "incoming/TURB-007/seal-check.png"
    storage.put_bytes(BUCKET, retry_obj, VALID_PNG)
    m4a_1 = make_msg(object_name=retry_obj, content_type="image/png", generation="4001", job_id="drill-4-retry", delivery_attempt=1)
    o4a_1 = await transient_worker.process_message(m4a_1)
    assert m4a_1.nacked and o4a_1.status == "NACKED_TRANSIENT"

    m4a_2 = make_msg(object_name=retry_obj, content_type="image/png", generation="4001", job_id="drill-4-retry", delivery_attempt=2)
    o4a_2 = await transient_worker.process_message(m4a_2)
    assert m4a_2.acked and o4a_2.status == "COMPLETED"

    # 4b) Corrupt PDF poison pill exhausts 5 attempts -> DLQ -> quarantine/ + Firestore QUARANTINED
    corrupt_obj = "incoming/PUMP-404/corrupt-report.pdf"
    storage.put_bytes(BUCKET, corrupt_obj, CORRUPT_PDF)
    for attempt in range(1, 6):
        mp = make_msg(
            object_name=corrupt_obj,
            content_type="application/pdf",
            generation="4002",
            job_id="drill-4-poison",
            delivery_attempt=attempt,
        )
        op = await worker.process_message(mp)
        assert mp.nacked
        if attempt == 5:
            assert op.status == "ROUTED_TO_DLQ"

    assert len(dlq_queue) == 1
    dlq_msg = dlq_queue.pop(0)
    q_outcome = await dlq_handler.handle_dlq_message(dlq_msg)
    assert dlq_msg.acked and q_outcome.status == "QUARANTINED"
    assert (BUCKET, "quarantine/PUMP-404/corrupt-report.pdf") in storage.objects

    lock_id = build_lock_doc_id(BUCKET, corrupt_obj, "4002")
    assert store.locks[lock_id]["status"] == "QUARANTINED"
    assert store.jobs["drill-4-poison"]["status"] == "QUARANTINED"

    print(
        f"[PASS] Drill 4 (Transient Backoff + Poison-Pill DLQ Quarantine): "
        f"transient_429=NACK->RECOVERED, poison_pill=5_ATTEMPTS->DLQ->{q_outcome.quarantine_uri}, "
        f"firestore_status={store.jobs['drill-4-poison']['status']}"
    )

    print("\nALL 4 OFFLINE DRILLS PASSED (0 failures, $0.00 cloud spend).")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(run_all_drills()))
