from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Callable

from opentelemetry.trace import Tracer

from ai_worker.config import WorkerSettings
from ai_worker.errors import PoisonPillError, TransientProcessingError
from ai_worker.gemini_client import SUPPORTED_MULTIMODAL_MIMES, MultimodalAnalyzer
from ai_worker.prefilter import DeterministicPreFilter
from ai_worker.schemas import (
    ObjectFinalizeEvent,
    ProcessedArtifactReport,
    TriageSummaryEvent,
)
from ai_worker.stores import (
    EventPublisher,
    IdempotencyJobStore,
    InMemoryPubSubMessage,
    ObjectStorage,
    PubSubMessageProtocol,
)
from ai_worker.telemetry import start_linked_worker_span


@dataclass(frozen=True)
class WorkerOutcome:
    status: str
    job_id: str
    asset_id: str
    processing_path: str | None = None
    processed_uri: str | None = None
    quarantine_uri: str | None = None
    finops_cost_usd: float = 0.0
    total_tokens: int = 0
    error: str | None = None


def build_processed_object_name(object_name: str, asset_id: str) -> str:
    stem = PurePosixPath(object_name).stem or "artifact"
    return f"processed/{asset_id}/{stem}.triage.json"


def build_quarantine_object_name(object_name: str, asset_id: str) -> str:
    filename = PurePosixPath(object_name).name or "unknown-artifact"
    return f"quarantine/{asset_id}/{filename}"


class ArtifactWorker:
    """
    Async Pub/Sub worker implementing the Deterministic Sandwich pattern:
      - JSON telemetry -> classic deterministic threshold pre-filter (0 tokens, $0.00, <5ms)
      - PNG/JPEG/PDF -> multimodal Gemini (`gemini-3.5-flash-lite`) + strict Pydantic validation
      - Firestore atomic idempotency lock on (bucket, object_name, generation)
      - Transient errors nack() for exponential backoff; poison pills route to DLQ after max attempts
    """

    def __init__(
        self,
        settings: WorkerSettings,
        store: IdempotencyJobStore,
        storage: ObjectStorage,
        publisher: EventPublisher,
        prefilter: DeterministicPreFilter,
        multimodal_client: MultimodalAnalyzer,
        tracer: Tracer | None = None,
        dlq_sink: Callable[[InMemoryPubSubMessage], None] | None = None,
    ) -> None:
        self._settings = settings
        self._store = store
        self._storage = storage
        self._publisher = publisher
        self._prefilter = prefilter
        self._multimodal_client = multimodal_client
        self._tracer = tracer
        self._dlq_sink = dlq_sink

    async def process_message(self, message: PubSubMessageProtocol) -> WorkerOutcome:
        try:
            payload = json.loads(message.data.decode("utf-8"))
            event = ObjectFinalizeEvent.model_validate(payload)
        except Exception as exc:
            message.nack()
            return WorkerOutcome(
                status="NACKED_INVALID_ENVELOPE",
                job_id="unknown",
                asset_id="UNKNOWN-ASSET",
                error=str(exc),
            )

        with start_linked_worker_span(
            name="scada.worker.process_artifact",
            traceparent=event.traceparent,
            tracer=self._tracer,
            attributes={
                "scada.job_id": event.job_id,
                "scada.asset_id": event.asset_id,
                "gcs.bucket": event.bucket,
                "gcs.object_name": event.name,
                "gcs.generation": event.generation,
                "gcs.content_type": event.contentType,
            },
        ) as span:
            acquired = await self._store.try_acquire_lock(
                bucket=event.bucket,
                object_name=event.name,
                generation=event.generation,
                job_id=event.job_id,
                asset_id=event.asset_id,
                content_type=event.contentType,
                traceparent=event.traceparent,
            )
            if not acquired:
                span.set_attribute("scada.idempotency.duplicate_skipped", True)
                message.ack()
                return WorkerOutcome(
                    status="DUPLICATE_SKIPPED",
                    job_id=event.job_id,
                    asset_id=event.asset_id,
                    processing_path=None,
                    finops_cost_usd=0.0,
                    total_tokens=0,
                )

            try:
                raw_bytes = await self._storage.download_bytes(event.bucket, event.name)
                mime = event.contentType.strip().lower()

                if mime == "application/json":
                    triage, finops = self._prefilter.evaluate(raw_bytes, fallback_asset_id=event.asset_id)
                    processing_path = "deterministic_prefilter"
                elif mime in SUPPORTED_MULTIMODAL_MIMES:
                    triage, finops = await self._multimodal_client.analyze(
                        asset_id=event.asset_id,
                        object_name=event.name,
                        content_type=mime,
                        raw_bytes=raw_bytes,
                    )
                    processing_path = "multimodal_ai"
                else:
                    raise PoisonPillError(f"Unsupported artifact MIME type: {mime}")

                report = ProcessedArtifactReport(
                    job_id=event.job_id,
                    asset_id=triage.asset_id,
                    bucket=event.bucket,
                    object_name=event.name,
                    generation=event.generation,
                    content_type=mime,
                    processing_path=processing_path,
                    traceparent=event.traceparent,
                    finops=finops,
                    triage=triage,
                )

                processed_name = build_processed_object_name(event.name, triage.asset_id)
                processed_uri = await self._storage.upload_json(
                    event.bucket,
                    processed_name,
                    report.model_dump_json(indent=2),
                )

                summary = TriageSummaryEvent(
                    job_id=report.job_id,
                    asset_id=triage.asset_id,
                    processing_path=processing_path,
                    severity=triage.severity,
                    loto_required=triage.loto_required,
                    ot_write_policy=triage.ot_write_policy,
                    confidence=triage.confidence,
                    processed_object_uri=processed_uri,
                    finops_cost_usd=finops.finops_cost_usd,
                    total_tokens=finops.total_tokens,
                    traceparent=event.traceparent,
                )

                await self._publisher.publish(
                    topic_id=self._settings.pubsub_triage_topic_id,
                    payload_json=summary.model_dump_json(),
                    ordering_key=triage.asset_id,
                    attributes={
                        "asset_id": triage.asset_id,
                        "processing_path": processing_path,
                        "severity": triage.severity,
                        "ot_write_policy": triage.ot_write_policy,
                    },
                )

                await self._store.mark_completed(
                    bucket=event.bucket,
                    object_name=event.name,
                    generation=event.generation,
                    report=report,
                    processed_uri=processed_uri,
                )

                span.set_attribute("scada.processing_path", processing_path)
                span.set_attribute("finops.total_tokens", finops.total_tokens)
                span.set_attribute("finops.cost_usd", finops.finops_cost_usd)

                message.ack()
                return WorkerOutcome(
                    status="COMPLETED",
                    job_id=report.job_id,
                    asset_id=triage.asset_id,
                    processing_path=processing_path,
                    processed_uri=processed_uri,
                    finops_cost_usd=finops.finops_cost_usd,
                    total_tokens=finops.total_tokens,
                )

            except TransientProcessingError as exc:
                await self._store.mark_retrying(
                    bucket=event.bucket,
                    object_name=event.name,
                    generation=event.generation,
                    job_id=event.job_id,
                    error=str(exc),
                )
                span.set_attribute("scada.error.transient", True)
                message.nack()
                return WorkerOutcome(
                    status="NACKED_TRANSIENT",
                    job_id=event.job_id,
                    asset_id=event.asset_id,
                    error=str(exc),
                )

            except PoisonPillError as exc:
                await self._store.mark_retrying(
                    bucket=event.bucket,
                    object_name=event.name,
                    generation=event.generation,
                    job_id=event.job_id,
                    error=str(exc),
                )
                span.set_attribute("scada.error.poison_pill", True)
                message.nack()

                attempt = int(message.delivery_attempt or 1)
                if self._dlq_sink is not None and attempt >= self._settings.max_delivery_attempts:
                    dlq_msg = InMemoryPubSubMessage(
                        data=message.data,
                        attributes={
                            **dict(message.attributes),
                            "CloudPubSubDeadLetterSourceDeliveryCount": str(attempt),
                            "poison_pill_reason": str(exc),
                        },
                        delivery_attempt=1,
                    )
                    self._dlq_sink(dlq_msg)
                    return WorkerOutcome(
                        status="ROUTED_TO_DLQ",
                        job_id=event.job_id,
                        asset_id=event.asset_id,
                        error=str(exc),
                    )

                return WorkerOutcome(
                    status="NACKED_POISON_PILL",
                    job_id=event.job_id,
                    asset_id=event.asset_id,
                    error=str(exc),
                )


class DLQQuarantineHandler:
    """
    Consumes messages from Dead-Letter Topic (`scada-artifacts-dlq` via `scada-artifacts-dlq-sub`),
    copies the bad object to `quarantine/{asset_id}/...`, and marks Firestore status=QUARANTINED.
    """

    def __init__(
        self,
        store: IdempotencyJobStore,
        storage: ObjectStorage,
        tracer: Tracer | None = None,
    ) -> None:
        self._store = store
        self._storage = storage
        self._tracer = tracer

    async def handle_dlq_message(self, message: PubSubMessageProtocol) -> WorkerOutcome:
        payload = json.loads(message.data.decode("utf-8"))
        event = ObjectFinalizeEvent.model_validate(payload)
        reason = message.attributes.get(
            "poison_pill_reason",
            f"Exceeded max delivery attempts ({message.attributes.get('CloudPubSubDeadLetterSourceDeliveryCount', '5')}).",
        )

        with start_linked_worker_span(
            name="scada.dlq.quarantine_artifact",
            traceparent=event.traceparent,
            tracer=self._tracer,
            attributes={
                "scada.job_id": event.job_id,
                "scada.asset_id": event.asset_id,
                "scada.quarantine.reason": reason,
            },
        ):
            quarantine_name = build_quarantine_object_name(event.name, event.asset_id)
            quarantine_uri = await self._storage.copy_object(event.bucket, event.name, quarantine_name)
            await self._store.mark_quarantined(
                bucket=event.bucket,
                object_name=event.name,
                generation=event.generation,
                job_id=event.job_id,
                quarantine_uri=quarantine_uri,
                error=reason,
            )
            message.ack()
            return WorkerOutcome(
                status="QUARANTINED",
                job_id=event.job_id,
                asset_id=event.asset_id,
                quarantine_uri=quarantine_uri,
                error=reason,
            )
