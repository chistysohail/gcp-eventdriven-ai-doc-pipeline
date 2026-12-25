#!/usr/bin/env python3
"""
Live 4-Drill Pipeline Verifier for gcp-eventdriven-ai-doc-pipeline.

Executes all 4 end-to-end architectural drills LIVE against real GCP resources using
production StreamingPull Pub/Sub subscriptions:
  - Cloud Storage (GCS) bucket + OBJECT_FINALIZE notifications (incoming/ -> processed/ & quarantine/)
  - Cloud Pub/Sub (scada-artifacts-ingest, scada-artifacts-worker-sub, scada-triage-completed, scada-artifacts-dlq)
  - Secret Manager (gemini-api-key loaded ONCE at startup and cached in memory)
  - Cloud Firestore (Native Mode: scada_idempotency atomic lock + triage_jobs status store)
  - Gemini 3.5 Flash Lite (gemini-3.5-flash-lite) with strict Pydantic TriageReport validation

Drills:
  Drill 1 (e-Gate):                JSON telemetry bypasses Gemini ($0.00, 0 tokens -> processed/)
  Drill 2 (Multimodal X-Ray):      PNG + PDF analyzed by gemini-3.5-flash-lite -> processed/ + ordered scada-triage-completed
  Drill 3 (Clipboard Idempotency): Duplicate delivery skipped via Firestore lock ($0.00, 0 tokens, 0 extra Gemini calls)
  Drill 4 (Side Chute):            Corrupt PDF fails >=5 attempts -> scada-artifacts-dlq -> quarantine/ + Firestore QUARANTINED
"""

from __future__ import annotations

import asyncio
import json
import struct
import sys
import threading
import time
import zlib
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "python-ai-worker"))

from google.cloud import firestore, pubsub_v1, storage
from google.protobuf.timestamp_pb2 import Timestamp
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from ai_worker.config import WorkerSettings
from ai_worker.gemini_client import GeminiMultimodalClient
from ai_worker.prefilter import DeterministicPreFilter
from ai_worker.schemas import ProcessedArtifactReport, TriageSummaryEvent
from ai_worker.secrets import GeminiApiKeyProvider
from ai_worker.stores import (
    FirestoreIdempotencyJobStore,
    GcsObjectStore,
    PubSubEventPublisher,
    build_lock_doc_id,
)
from ai_worker.worker import ArtifactWorker, DLQQuarantineHandler, WorkerOutcome

TRACEPARENT = "00-9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d-1234567890abcdef-01"
CORRUPT_PDF = b"CORRUPTED-NOT-A-PDF-BYTES-FOR-DLQ-DRILL"


def make_thermal_png(width: int = 128, height: int = 128) -> bytes:
    """Generate a valid RGB PNG depicting a simulated industrial pump bearing thermal hotspot."""
    raw_rows = bytearray()
    cx, cy = width // 2, height // 2
    for y in range(height):
        raw_rows.append(0)  # PNG filter type 0 (None)
        for x in range(width):
            dist2 = (x - cx) ** 2 + (y - cy) ** 2
            if dist2 < 18**2:
                r, g, b = 255, 245, 200  # White-hot bearing core (>95C)
            elif dist2 < 34**2:
                r, g, b = 245, 70, 20    # High-temp orange/red thermal halo
            elif dist2 < 48**2:
                r, g, b = 220, 180, 30   # Warm yellow/green transition
            else:
                r, g, b = 20, 40, 120    # Cool ambient steel housing (blue)
            raw_rows.extend((r, g, b))

    def png_chunk(chunk_type: bytes, data: bytes) -> bytes:
        crc = zlib.crc32(chunk_type + data) & 0xFFFFFFFF
        return struct.pack(">I", len(data)) + chunk_type + data + struct.pack(">I", crc)

    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    idat = zlib.compress(bytes(raw_rows), level=6)
    return (
        b"\x89PNG\r\n\x1a\n"
        + png_chunk(b"IHDR", ihdr)
        + png_chunk(b"IDAT", idat)
        + png_chunk(b"IEND", b"")
    )


def make_inspection_pdf() -> bytes:
    """Generate a minimal spec-compliant PDF 1.4 containing a realistic SCADA inspection report."""
    lines = [
        "SCADA FIELD INSPECTION REPORT - ASSET COMP-101",
        "Date: 2026-12-25 | Policy: Read-Only Advisory Triage",
        "Component: Main Discharge Compressor Bearing Housing",
        "Findings: Visual seal check normal. Oil sight glass clear at 78 percent.",
        "Measured casing temp: 62.4 C (Normal limit: < 75.0 C).",
        "Measured vibration RMS: 2.1 mm/s (Normal limit: < 4.5 mm/s).",
        "Recommendation: Continue routine monitoring. No LOTO required.",
    ]
    text_ops = ["BT", "/F1 11 Tf", "50 740 Td", "16 TL"]
    for idx, line in enumerate(lines):
        escaped = line.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
        text_ops.append(f"({escaped}) Tj" if idx == 0 else f"T* ({escaped}) Tj")
    text_ops.append("ET")
    stream_bytes = ("\n".join(text_ops) + "\n").encode("latin-1")

    objects = [
        b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n",
        b"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n",
        b"3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>\nendobj\n",
        b"4 0 obj\n<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>\nendobj\n",
        (
            f"5 0 obj\n<< /Length {len(stream_bytes)} >>\nstream\n".encode("latin-1")
            + stream_bytes
            + b"endstream\nendobj\n"
        ),
    ]

    out = bytearray(b"%PDF-1.4\n")
    offsets = [0]
    for obj in objects:
        offsets.append(len(out))
        out.extend(obj)

    xref_pos = len(out)
    out.extend(f"xref\n0 {len(offsets)}\n".encode("latin-1"))
    out.extend(b"0000000000 65535 f \n")
    for off in offsets[1:]:
        out.extend(f"{off:010d} 00000 n \n".encode("latin-1"))

    out.extend(
        (
            f"trailer\n<< /Size {len(offsets)} /Root 1 0 R >>\n"
            f"startxref\n{xref_pos}\n%%EOF\n"
        ).encode("latin-1")
    )
    return bytes(out)


@dataclass
class RecordedWorkerEvent:
    object_name: str
    generation: str
    delivery_attempt: int
    raw_data: bytes
    attributes: dict[str, str]
    outcome: WorkerOutcome


@dataclass
class RecordedDlqEvent:
    object_name: str
    generation: str
    dlq_source_delivery_count: str
    outcome: WorkerOutcome


@dataclass
class RecordedTriageEvent:
    job_id: str
    ordering_key: str
    summary: TriageSummaryEvent


def purge_subscription(subscriber: pubsub_v1.SubscriberClient, sub_path: str) -> None:
    """Fast-forward subscription cursor to now via Pub/Sub Seek so drills start clean without unary Pull races."""
    ts = Timestamp()
    ts.FromDatetime(datetime.now(timezone.utc))
    subscriber.seek(request={"subscription": sub_path, "time": ts})


def upload_incoming_artifact(
    gcs_client: storage.Client,
    bucket_name: str,
    object_name: str,
    payload: bytes,
    content_type: str,
    job_id: str,
    traceparent: str,
    run_id: str,
) -> str:
    """Upload bytes to incoming/ with W3C traceparent & job-id metadata; return GCS generation."""
    blob = gcs_client.bucket(bucket_name).blob(object_name)
    blob.metadata = {
        "traceparent": traceparent,
        "job-id": job_id,
        "drill-run-id": run_id,
    }
    blob.upload_from_string(payload, content_type=content_type)
    blob.reload()
    return str(blob.generation)


async def wait_until(predicate, *, timeout_s: float, label: str):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        val = predicate()
        if val is not None:
            return val
        await asyncio.sleep(0.5)
    raise TimeoutError(f"Timed out after {timeout_s:.0f}s waiting for {label}")


async def run_live_drills() -> int:
    settings = WorkerSettings(worker_mock_mode=False, max_delivery_attempts=5)
    project_id = settings.gcp_project_id
    bucket_name = settings.artifacts_bucket
    run_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    print("=== Event-Driven Multimodal AI Pipeline: LIVE 4-Drill GCP Verifier ===", flush=True)
    print(f"Timestamp (UTC): {run_ts}", flush=True)
    print(f"GCP Project:     {project_id}", flush=True)
    print(f"GCS Bucket:      gs://{bucket_name}", flush=True)
    print(f"Gemini Model:    {settings.gemini_model}", flush=True)
    print("Firestore Store: (default) [collections: triage_jobs, scada_idempotency]\n", flush=True)

    # 1. Load Gemini API key ONCE from Secret Manager and cache in memory
    key_provider = GeminiApiKeyProvider(
        project_id=project_id,
        secret_name=settings.gemini_secret_name,
        mock_mode=False,
    )
    key_provider.load_at_startup()
    assert key_provider.fetch_count == 1
    print(
        f"[OK] Secret Manager startup cache verified: secret={settings.gemini_secret_name}, "
        f"fetch_count={key_provider.fetch_count} (key redacted)",
        flush=True,
    )

    # 2. Initialize real GCP clients and worker components
    gcs_client = storage.Client(project=project_id)
    fs_client = firestore.Client(project=project_id)
    subscriber = pubsub_v1.SubscriberClient()
    triage_subscriber = pubsub_v1.SubscriberClient()
    raw_publisher = pubsub_v1.PublisherClient()

    ingest_topic_path = raw_publisher.topic_path(project_id, "scada-artifacts-ingest")
    worker_sub_path = subscriber.subscription_path(project_id, settings.pubsub_subscription_id)
    dlq_sub_path = subscriber.subscription_path(project_id, settings.pubsub_dlq_subscription_id)
    triage_sub_path = triage_subscriber.subscription_path(project_id, "scada-triage-completed-sub")

    for name, sub_client, path in [
        ("worker_sub", subscriber, worker_sub_path),
        ("dlq_sub", subscriber, dlq_sub_path),
        ("triage_completed_sub", triage_subscriber, triage_sub_path),
    ]:
        purge_subscription(sub_client, path)
    run_start_utc = datetime.now(timezone.utc)

    store = FirestoreIdempotencyJobStore(
        project_id=project_id,
        lock_collection="scada_idempotency",
        job_collection="triage_jobs",
    )
    obj_storage = GcsObjectStore()
    event_publisher = PubSubEventPublisher(project_id=project_id)
    prefilter = DeterministicPreFilter(settings)
    gemini = GeminiMultimodalClient(
        key_provider=key_provider,
        model=settings.gemini_model,
        max_schema_retries=settings.max_schema_retries,
    )

    exporter = InMemorySpanExporter()
    tracer_provider = TracerProvider()
    tracer_provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = tracer_provider.get_tracer("scada.live.verifier")

    worker = ArtifactWorker(
        settings=settings,
        store=store,
        storage=obj_storage,
        publisher=event_publisher,
        prefilter=prefilter,
        multimodal_client=gemini,
        tracer=tracer,
        dlq_sink=None,  # Real GCP Pub/Sub Dead-Letter Policy routes poison pills
    )
    dlq_handler = DLQQuarantineHandler(store=store, storage=obj_storage, tracer=tracer)

    loop = asyncio.get_running_loop()
    lock = threading.Lock()
    worker_events: list[RecordedWorkerEvent] = []
    dlq_events: list[RecordedDlqEvent] = []
    triage_events: list[RecordedTriageEvent] = []

    def on_worker_message(msg: pubsub_v1.subscriber.message.Message) -> None:
        try:
            body: dict[str, Any] = json.loads(msg.data.decode("utf-8"))
        except Exception:
            msg.ack()
            return

        obj_name = str(body.get("name", ""))
        gen = str(body.get("generation", ""))
        meta = body.get("metadata") or {}
        if meta.get("drill-run-id") != run_ts:
            msg.ack()
            return

        attempt = int(msg.delivery_attempt or 1)
        outcome = asyncio.run_coroutine_threadsafe(worker.process_message(msg), loop).result(timeout=90)
        rec = RecordedWorkerEvent(
            object_name=obj_name,
            generation=gen,
            delivery_attempt=attempt,
            raw_data=bytes(msg.data),
            attributes=dict(msg.attributes),
            outcome=outcome,
        )
        with lock:
            worker_events.append(rec)
        if outcome.status in {"NACKED_POISON_PILL", "NACKED_TRANSIENT"}:
            print(
                f"  [worker StreamingPull attempt={attempt}] object={obj_name} status={outcome.status} "
                f"(nacked -> Pub/Sub backoff), reason={outcome.error}",
                flush=True,
            )

    def on_dlq_message(msg: pubsub_v1.subscriber.message.Message) -> None:
        try:
            body: dict[str, Any] = json.loads(msg.data.decode("utf-8"))
        except Exception:
            msg.ack()
            return

        obj_name = str(body.get("name", ""))
        gen = str(body.get("generation", ""))
        dlq_count = str(msg.attributes.get("CloudPubSubDeadLetterSourceDeliveryCount", "unknown"))
        outcome = asyncio.run_coroutine_threadsafe(dlq_handler.handle_dlq_message(msg), loop).result(timeout=60)
        with lock:
            dlq_events.append(
                RecordedDlqEvent(
                    object_name=obj_name,
                    generation=gen,
                    dlq_source_delivery_count=dlq_count,
                    outcome=outcome,
                )
            )

    def on_triage_message(msg: pubsub_v1.subscriber.message.Message) -> None:
        try:
            summary = TriageSummaryEvent.model_validate_json(msg.data.decode("utf-8"))
            with lock:
                triage_events.append(
                    RecordedTriageEvent(
                        job_id=summary.job_id,
                        ordering_key=msg.ordering_key or "",
                        summary=summary,
                    )
                )
        except Exception:
            pass
        finally:
            msg.ack()

    f_worker = subscriber.subscribe(worker_sub_path, callback=on_worker_message)
    f_dlq = subscriber.subscribe(dlq_sub_path, callback=on_dlq_message)
    f_triage = triage_subscriber.subscribe(triage_sub_path, callback=on_triage_message)
    await asyncio.sleep(1.5)

    try:
        # =====================================================================
        # DRILL 1 (e-Gate): JSON telemetry bypasses Gemini ($0.00, 0 tokens -> processed/)
        # =====================================================================
        print("\n--- Drill 1 (e-Gate): Deterministic JSON Pre-Filter ---", flush=True)
        d1_obj = "incoming/PUMP-042/scada-telemetry.json"
        d1_job = "live-drill-1-json"
        d1_payload = json.dumps(
            {
                "asset_id": "PUMP-042",
                "bearing_temp_c": 93.4,
                "vibration_mm_s": 5.4,
                "suction_pressure_bar": 1.05,
                "timestamp": "2026-12-25T03:55:00Z",
            },
            indent=2,
        ).encode("utf-8")
        d1_gen = upload_incoming_artifact(
            gcs_client, bucket_name, d1_obj, d1_payload, "application/json", d1_job, TRACEPARENT, run_ts
        )
        print(f"Uploaded gs://{bucket_name}/{d1_obj} (generation={d1_gen})", flush=True)

        w1 = await wait_until(
            lambda: next((e for e in worker_events if e.generation == d1_gen and e.outcome.status == "COMPLETED"), None),
            timeout_s=45.0,
            label="Drill 1 completion",
        )
        t1 = await wait_until(
            lambda: next(
                (e for e in triage_events if e.job_id == d1_job and e.summary.published_at_utc >= run_start_utc),
                None,
            ),
            timeout_s=30.0,
            label="Drill 1 triage_completed event",
        )

        assert w1.outcome.processing_path == "deterministic_prefilter"
        assert w1.outcome.total_tokens == 0 and w1.outcome.finops_cost_usd == 0.0
        assert gemini.call_count == 0
        assert t1.ordering_key == "PUMP-042"

        d1_processed_blob = gcs_client.bucket(bucket_name).blob("processed/PUMP-042/scada-telemetry.triage.json")
        assert d1_processed_blob.exists()
        d1_report = ProcessedArtifactReport.model_validate_json(d1_processed_blob.download_as_text())
        assert d1_report.triage.severity == "CRITICAL"
        assert d1_report.triage.loto_required is True
        assert d1_report.triage.ot_write_policy == "read_only"

        d1_fs = fs_client.collection("triage_jobs").document(d1_job).get().to_dict() or {}
        assert d1_fs.get("status") == "COMPLETED"
        assert d1_fs.get("processing_path") == "deterministic_prefilter"

        print(
            f"[PASS] Drill 1 (e-Gate): path={w1.outcome.processing_path}, severity={d1_report.triage.severity}, "
            f"loto={d1_report.triage.loto_required}, gemini_calls={gemini.call_count}, "
            f"tokens={w1.outcome.total_tokens}, cost=${w1.outcome.finops_cost_usd:.6f}, "
            f"latency={d1_report.finops.latency_ms:.3f}ms, processed_uri={w1.outcome.processed_uri}, "
            f"ordering_key={t1.ordering_key}",
            flush=True,
        )

        # =====================================================================
        # DRILL 2 (Multimodal X-Ray): PNG + PDF analyzed by gemini-3.5-flash-lite
        # =====================================================================
        print("\n--- Drill 2 (Multimodal X-Ray): PNG + PDF -> gemini-3.5-flash-lite ---", flush=True)
        calls_before_png = gemini.call_count
        d2_png_obj = "incoming/PUMP-088/thermal-hotspot.png"
        d2_png_job = "live-drill-2-png"
        d2_png_gen = upload_incoming_artifact(
            gcs_client, bucket_name, d2_png_obj, make_thermal_png(), "image/png", d2_png_job, TRACEPARENT, run_ts
        )
        print(f"Uploaded gs://{bucket_name}/{d2_png_obj} (generation={d2_png_gen})", flush=True)

        w2_png = await wait_until(
            lambda: next((e for e in worker_events if e.generation == d2_png_gen and e.outcome.status == "COMPLETED"), None),
            timeout_s=60.0,
            label="Drill 2a PNG completion",
        )
        t2_png = await wait_until(
            lambda: next(
                (e for e in triage_events if e.job_id == d2_png_job and e.summary.published_at_utc >= run_start_utc),
                None,
            ),
            timeout_s=30.0,
            label="Drill 2a PNG triage_completed event",
        )
        assert w2_png.outcome.processing_path == "multimodal_ai"
        assert w2_png.outcome.total_tokens > 0 and w2_png.outcome.finops_cost_usd > 0.0
        assert gemini.call_count >= calls_before_png + 1

        d2_png_blob = gcs_client.bucket(bucket_name).blob("processed/PUMP-088/thermal-hotspot.triage.json")
        assert d2_png_blob.exists()
        d2_png_report = ProcessedArtifactReport.model_validate_json(d2_png_blob.download_as_text())
        assert d2_png_report.triage.ot_write_policy == "read_only"
        assert t2_png.ordering_key == d2_png_report.triage.asset_id

        # 2b) Real PDF inspection report
        calls_before_pdf = gemini.call_count
        d2_pdf_obj = "incoming/COMP-101/inspection-report.pdf"
        d2_pdf_job = "live-drill-2-pdf"
        d2_pdf_gen = upload_incoming_artifact(
            gcs_client, bucket_name, d2_pdf_obj, make_inspection_pdf(), "application/pdf", d2_pdf_job, TRACEPARENT, run_ts
        )
        print(f"Uploaded gs://{bucket_name}/{d2_pdf_obj} (generation={d2_pdf_gen})", flush=True)

        w2_pdf = await wait_until(
            lambda: next((e for e in worker_events if e.generation == d2_pdf_gen and e.outcome.status == "COMPLETED"), None),
            timeout_s=60.0,
            label="Drill 2b PDF completion",
        )
        t2_pdf = await wait_until(
            lambda: next(
                (e for e in triage_events if e.job_id == d2_pdf_job and e.summary.published_at_utc >= run_start_utc),
                None,
            ),
            timeout_s=30.0,
            label="Drill 2b PDF triage_completed event",
        )
        assert w2_pdf.outcome.processing_path == "multimodal_ai"
        assert w2_pdf.outcome.total_tokens > 0 and w2_pdf.outcome.finops_cost_usd > 0.0
        assert gemini.call_count >= calls_before_pdf + 1
        assert key_provider.fetch_count == 1

        d2_pdf_blob = gcs_client.bucket(bucket_name).blob("processed/COMP-101/inspection-report.triage.json")
        assert d2_pdf_blob.exists()
        d2_pdf_report = ProcessedArtifactReport.model_validate_json(d2_pdf_blob.download_as_text())
        assert d2_pdf_report.triage.ot_write_policy == "read_only"
        assert t2_pdf.ordering_key == d2_pdf_report.triage.asset_id

        spans = exporter.get_finished_spans()
        linked_trace_ids = {f"{link.context.trace_id:032x}" for span in spans for link in span.links}
        assert "9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d" in linked_trace_ids

        print(
            f"[PASS] Drill 2a (PNG X-Ray): model={settings.gemini_model}, severity={d2_png_report.triage.severity}, "
            f"loto={d2_png_report.triage.loto_required}, tokens={w2_png.outcome.total_tokens}, "
            f"cost=${w2_png.outcome.finops_cost_usd:.6f}, latency={d2_png_report.finops.latency_ms:.1f}ms, "
            f"ordering_key={t2_png.ordering_key}, processed_uri={w2_png.outcome.processed_uri}",
            flush=True,
        )
        print(
            f"[PASS] Drill 2b (PDF X-Ray): model={settings.gemini_model}, severity={d2_pdf_report.triage.severity}, "
            f"loto={d2_pdf_report.triage.loto_required}, tokens={w2_pdf.outcome.total_tokens}, "
            f"cost=${w2_pdf.outcome.finops_cost_usd:.6f}, latency={d2_pdf_report.finops.latency_ms:.1f}ms, "
            f"ordering_key={t2_pdf.ordering_key}, processed_uri={w2_pdf.outcome.processed_uri}, "
            f"secret_fetches={key_provider.fetch_count}, otel_linked=True",
            flush=True,
        )

        # =====================================================================
        # DRILL 3 (Clipboard Idempotency): Duplicate delivery skipped ($0.00, 0 tokens)
        # =====================================================================
        print("\n--- Drill 3 (Clipboard Idempotency): Duplicate Pub/Sub Delivery Skip ---", flush=True)
        calls_before_dup = gemini.call_count
        dup_pub_id = raw_publisher.publish(
            ingest_topic_path,
            w2_png.raw_data,
            **{k: str(v) for k, v in w2_png.attributes.items()},
        ).result(timeout=30)
        print(
            f"Re-published duplicate OBJECT_FINALIZE to scada-artifacts-ingest "
            f"(pub_msg_id={dup_pub_id}, object={d2_png_obj}, generation={d2_png_gen})",
            flush=True,
        )

        w3 = await wait_until(
            lambda: next(
                (e for e in worker_events if e.generation == d2_png_gen and e.outcome.status == "DUPLICATE_SKIPPED"),
                None,
            ),
            timeout_s=45.0,
            label="Drill 3 duplicate skip",
        )
        assert w3.outcome.total_tokens == 0 and w3.outcome.finops_cost_usd == 0.0
        assert gemini.call_count == calls_before_dup

        print(
            f"[PASS] Drill 3 (Clipboard Idempotency): status={w3.outcome.status}, "
            f"additional_gemini_calls={gemini.call_count - calls_before_dup}, "
            f"tokens={w3.outcome.total_tokens}, cost=${w3.outcome.finops_cost_usd:.6f}",
            flush=True,
        )

        # =====================================================================
        # DRILL 4 (Side Chute): Corrupt PDF fails 5 attempts -> DLQ -> quarantine/ + Firestore QUARANTINED
        # =====================================================================
        print("\n--- Drill 4 (Side Chute): Corrupt PDF -> 5 Pub/Sub Attempts -> DLQ -> Quarantine ---", flush=True)
        d4_obj = "incoming/PUMP-404/corrupt-report.pdf"
        d4_job = "live-drill-4-poison"
        calls_before_poison = gemini.call_count
        d4_gen = upload_incoming_artifact(
            gcs_client, bucket_name, d4_obj, CORRUPT_PDF, "application/pdf", d4_job, TRACEPARENT, run_ts
        )
        print(f"Uploaded poison-pill gs://{bucket_name}/{d4_obj} (generation={d4_gen})", flush=True)
        print("StreamingPull worker will nack each attempt until GCP Pub/Sub forwards to scada-artifacts-dlq...", flush=True)

        dlq_rec = await wait_until(
            lambda: next((e for e in dlq_events if e.generation == d4_gen), None),
            timeout_s=480.0,
            label="Drill 4 DLQ forwarding and quarantine",
        )

        with lock:
            poison_attempts = [e.delivery_attempt for e in worker_events if e.generation == d4_gen]

        assert len(poison_attempts) >= 5, f"Expected >=5 failed delivery attempts, saw {poison_attempts}"
        assert dlq_rec.outcome.status == "QUARANTINED"
        assert gemini.call_count == calls_before_poison

        q_blob = gcs_client.bucket(bucket_name).blob("quarantine/PUMP-404/corrupt-report.pdf")
        assert q_blob.exists()

        lock_id = build_lock_doc_id(bucket_name, d4_obj, d4_gen)
        lock_doc = fs_client.collection("scada_idempotency").document(lock_id).get().to_dict() or {}
        job_doc = fs_client.collection("triage_jobs").document(d4_job).get().to_dict() or {}
        assert lock_doc.get("status") == "QUARANTINED"
        assert job_doc.get("status") == "QUARANTINED"

        print(
            f"[PASS] Drill 4 (Side Chute DLQ Quarantine): attempts={poison_attempts}, "
            f"dlq_source_delivery_count={dlq_rec.dlq_source_delivery_count}, "
            f"quarantine_uri={dlq_rec.outcome.quarantine_uri}, "
            f"firestore_triage_job_status={job_doc.get('status')}, "
            f"firestore_lock_status={lock_doc.get('status')}, "
            f"gemini_calls_wasted={gemini.call_count - calls_before_poison}",
            flush=True,
        )

        total_cost = (
            w1.outcome.finops_cost_usd
            + w2_png.outcome.finops_cost_usd
            + w2_pdf.outcome.finops_cost_usd
            + w3.outcome.finops_cost_usd
        )
        total_tokens = (
            w1.outcome.total_tokens
            + w2_png.outcome.total_tokens
            + w2_pdf.outcome.total_tokens
            + w3.outcome.total_tokens
        )
        print(
            f"\nALL 4 LIVE GCP DRILLS PASSED (0 failures, total_tokens={total_tokens}, "
            f"total_gemini_cost=${total_cost:.6f}, secret_fetches={key_provider.fetch_count}).",
            flush=True,
        )
        return 0
    finally:
        await asyncio.sleep(0.5)
        f_worker.cancel()
        f_dlq.cancel()
        f_triage.cancel()
        for fut in (f_worker, f_dlq, f_triage):
            try:
                fut.result(timeout=5)
            except Exception:
                pass
        subscriber.close()
        triage_subscriber.close()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(run_live_drills()))
