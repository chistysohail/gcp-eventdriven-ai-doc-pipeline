from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Protocol

from ai_worker.schemas import ProcessedArtifactReport


def build_lock_doc_id(bucket: str, object_name: str, generation: str) -> str:
    """Deterministic Firestore document ID keyed on immutable (bucket, object_name, generation)."""
    raw = f"{bucket}::{object_name}::{generation}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


@dataclass
class InMemoryPubSubMessage:
    data: bytes
    attributes: dict[str, str] = field(default_factory=dict)
    message_id: str = "msg-1"
    delivery_attempt: int = 1
    acked: bool = False
    nacked: bool = False

    def ack(self) -> None:
        self.acked = True

    def nack(self) -> None:
        self.nacked = True


class PubSubMessageProtocol(Protocol):
    data: bytes
    attributes: dict[str, str]
    delivery_attempt: int | None

    def ack(self) -> None: ...
    def nack(self) -> None: ...


class IdempotencyJobStore(Protocol):
    async def try_acquire_lock(
        self,
        bucket: str,
        object_name: str,
        generation: str,
        job_id: str,
        asset_id: str,
        content_type: str,
        traceparent: str | None,
    ) -> bool: ...

    async def mark_completed(
        self,
        bucket: str,
        object_name: str,
        generation: str,
        report: ProcessedArtifactReport,
        processed_uri: str,
    ) -> None: ...

    async def mark_retrying(
        self,
        bucket: str,
        object_name: str,
        generation: str,
        job_id: str,
        error: str,
    ) -> None: ...

    async def mark_quarantined(
        self,
        bucket: str,
        object_name: str,
        generation: str,
        job_id: str,
        quarantine_uri: str,
        error: str,
    ) -> None: ...


class InMemoryIdempotencyJobStore:
    """Offline mock Firestore store enforcing atomic idempotency locks and job state tracking."""

    def __init__(self) -> None:
        self.locks: dict[str, dict[str, Any]] = {}
        self.jobs: dict[str, dict[str, Any]] = {}

    async def try_acquire_lock(
        self,
        bucket: str,
        object_name: str,
        generation: str,
        job_id: str,
        asset_id: str,
        content_type: str,
        traceparent: str | None,
    ) -> bool:
        doc_id = build_lock_doc_id(bucket, object_name, generation)
        existing = self.locks.get(doc_id)
        if existing and existing["status"] in {"PROCESSING", "COMPLETED", "QUARANTINED"}:
            return False

        now = datetime.now(timezone.utc).isoformat()
        self.locks[doc_id] = {
            "bucket": bucket,
            "object_name": object_name,
            "generation": generation,
            "job_id": job_id,
            "status": "PROCESSING",
            "updated_at_utc": now,
        }
        self.jobs[job_id] = {
            "job_id": job_id,
            "asset_id": asset_id,
            "bucket": bucket,
            "object_name": object_name,
            "generation": generation,
            "content_type": content_type,
            "status": "PROCESSING",
            "processing_path": None,
            "traceparent": traceparent,
            "ot_write_policy": "read_only",
            "finops": {
                "model": None,
                "input_tokens": 0,
                "output_tokens": 0,
                "total_tokens": 0,
                "finops_cost_usd": 0.0,
                "latency_ms": 0.0,
            },
            "updated_at_utc": now,
        }
        return True

    async def mark_completed(
        self,
        bucket: str,
        object_name: str,
        generation: str,
        report: ProcessedArtifactReport,
        processed_uri: str,
    ) -> None:
        doc_id = build_lock_doc_id(bucket, object_name, generation)
        now = datetime.now(timezone.utc).isoformat()
        self.locks[doc_id] = {
            "bucket": bucket,
            "object_name": object_name,
            "generation": generation,
            "job_id": report.job_id,
            "status": "COMPLETED",
            "processing_path": report.processing_path,
            "processed_uri": processed_uri,
            "updated_at_utc": now,
        }
        self.jobs[report.job_id] = {
            "job_id": report.job_id,
            "asset_id": report.asset_id,
            "bucket": bucket,
            "object_name": object_name,
            "generation": generation,
            "content_type": report.content_type,
            "status": "COMPLETED",
            "processing_path": report.processing_path,
            "processed_uri": processed_uri,
            "traceparent": report.traceparent,
            "ot_write_policy": report.triage.ot_write_policy,
            "severity": report.triage.severity,
            "loto_required": report.triage.loto_required,
            "finops": report.finops.model_dump(),
            "updated_at_utc": now,
        }

    async def mark_retrying(
        self,
        bucket: str,
        object_name: str,
        generation: str,
        job_id: str,
        error: str,
    ) -> None:
        doc_id = build_lock_doc_id(bucket, object_name, generation)
        now = datetime.now(timezone.utc).isoformat()
        if doc_id in self.locks:
            self.locks[doc_id]["status"] = "RETRYING"
            self.locks[doc_id]["last_error"] = error
            self.locks[doc_id]["updated_at_utc"] = now
        if job_id in self.jobs:
            self.jobs[job_id]["status"] = "RETRYING"
            self.jobs[job_id]["error_message"] = error
            self.jobs[job_id]["updated_at_utc"] = now

    async def mark_quarantined(
        self,
        bucket: str,
        object_name: str,
        generation: str,
        job_id: str,
        quarantine_uri: str,
        error: str,
    ) -> None:
        doc_id = build_lock_doc_id(bucket, object_name, generation)
        now = datetime.now(timezone.utc).isoformat()
        self.locks[doc_id] = {
            "bucket": bucket,
            "object_name": object_name,
            "generation": generation,
            "job_id": job_id,
            "status": "QUARANTINED",
            "quarantine_uri": quarantine_uri,
            "error_message": error,
            "updated_at_utc": now,
        }
        job = self.jobs.get(job_id, {"job_id": job_id, "bucket": bucket, "object_name": object_name})
        job.update(
            {
                "status": "QUARANTINED",
                "quarantine_uri": quarantine_uri,
                "error_message": error,
                "ot_write_policy": "read_only",
                "updated_at_utc": now,
            }
        )
        self.jobs[job_id] = job


class ObjectStorage(Protocol):
    async def download_bytes(self, bucket: str, object_name: str) -> bytes: ...
    async def upload_json(self, bucket: str, object_name: str, payload_json: str) -> str: ...
    async def copy_object(self, bucket: str, src_name: str, dst_name: str) -> str: ...


class InMemoryObjectStore:
    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}

    def put_bytes(self, bucket: str, object_name: str, data: bytes) -> None:
        self.objects[(bucket, object_name)] = data

    async def download_bytes(self, bucket: str, object_name: str) -> bytes:
        key = (bucket, object_name)
        if key not in self.objects:
            raise FileNotFoundError(f"Object gs://{bucket}/{object_name} not found.")
        return self.objects[key]

    async def upload_json(self, bucket: str, object_name: str, payload_json: str) -> str:
        self.objects[(bucket, object_name)] = payload_json.encode("utf-8")
        return f"gs://{bucket}/{object_name}"

    async def copy_object(self, bucket: str, src_name: str, dst_name: str) -> str:
        data = await self.download_bytes(bucket, src_name)
        self.objects[(bucket, dst_name)] = data
        return f"gs://{bucket}/{dst_name}"


@dataclass(frozen=True)
class PublishedEvent:
    topic_id: str
    payload_json: str
    ordering_key: str
    attributes: dict[str, str]


class EventPublisher(Protocol):
    async def publish(
        self,
        topic_id: str,
        payload_json: str,
        ordering_key: str,
        attributes: dict[str, str] | None = None,
    ) -> str: ...


class InMemoryEventPublisher:
    def __init__(self) -> None:
        self.events: list[PublishedEvent] = []

    async def publish(
        self,
        topic_id: str,
        payload_json: str,
        ordering_key: str,
        attributes: dict[str, str] | None = None,
    ) -> str:
        if not ordering_key:
            raise ValueError("ordering_key is required for ordered Pub/Sub publishing.")
        self.events.append(
            PublishedEvent(
                topic_id=topic_id,
                payload_json=payload_json,
                ordering_key=ordering_key,
                attributes=dict(attributes or {}),
            )
        )
        return f"pub-{len(self.events)}"


class GcsObjectStore:
    """Production Google Cloud Storage adapter."""

    def __init__(self) -> None:
        from google.cloud import storage

        self._client = storage.Client()

    async def download_bytes(self, bucket: str, object_name: str) -> bytes:
        blob = self._client.bucket(bucket).blob(object_name)
        return blob.download_as_bytes()

    async def upload_json(self, bucket: str, object_name: str, payload_json: str) -> str:
        blob = self._client.bucket(bucket).blob(object_name)
        blob.upload_from_string(payload_json, content_type="application/json")
        return f"gs://{bucket}/{object_name}"

    async def copy_object(self, bucket: str, src_name: str, dst_name: str) -> str:
        b = self._client.bucket(bucket)
        src_blob = b.blob(src_name)
        b.copy_blob(src_blob, b, new_name=dst_name)
        return f"gs://{bucket}/{dst_name}"


class PubSubEventPublisher:
    """Production Pub/Sub publisher with message ordering enabled (`ordering_key=asset_id`)."""

    def __init__(self, project_id: str) -> None:
        from google.cloud import pubsub_v1

        self._project_id = project_id
        self._publisher = pubsub_v1.PublisherClient(
            publisher_options=pubsub_v1.types.PublisherOptions(enable_message_ordering=True)
        )

    async def publish(
        self,
        topic_id: str,
        payload_json: str,
        ordering_key: str,
        attributes: dict[str, str] | None = None,
    ) -> str:
        topic_path = self._publisher.topic_path(self._project_id, topic_id)
        future = self._publisher.publish(
            topic_path,
            payload_json.encode("utf-8"),
            ordering_key=ordering_key,
            **(attributes or {}),
        )
        return str(future.result(timeout=30))


class FirestoreIdempotencyJobStore:
    """Production Firestore store using atomic transactions for (bucket, object_name, generation) locks."""

    def __init__(self, project_id: str, lock_collection: str = "scada_idempotency", job_collection: str = "triage_jobs") -> None:
        from google.cloud import firestore

        self._client = firestore.Client(project=project_id)
        self._lock_collection = lock_collection
        self._job_collection = job_collection

    async def try_acquire_lock(
        self,
        bucket: str,
        object_name: str,
        generation: str,
        job_id: str,
        asset_id: str,
        content_type: str,
        traceparent: str | None,
    ) -> bool:
        from google.cloud import firestore

        doc_id = build_lock_doc_id(bucket, object_name, generation)
        lock_ref = self._client.collection(self._lock_collection).document(doc_id)
        job_ref = self._client.collection(self._job_collection).document(job_id)

        @firestore.transactional
        def _txn(transaction: Any) -> bool:
            snap = lock_ref.get(transaction=transaction)
            if snap.exists:
                data = snap.to_dict() or {}
                if data.get("status") in {"PROCESSING", "COMPLETED", "QUARANTINED"}:
                    return False

            now = datetime.now(timezone.utc).isoformat()
            transaction.set(
                lock_ref,
                {
                    "bucket": bucket,
                    "object_name": object_name,
                    "generation": generation,
                    "job_id": job_id,
                    "status": "PROCESSING",
                    "updated_at_utc": now,
                },
            )
            transaction.set(
                job_ref,
                {
                    "job_id": job_id,
                    "asset_id": asset_id,
                    "bucket": bucket,
                    "object_name": object_name,
                    "content_type": content_type,
                    "status": "PROCESSING",
                    "traceparent": traceparent,
                    "ot_write_policy": "read_only",
                    "updated_at_utc": now,
                },
                merge=True,
            )
            return True

        return bool(_txn(self._client.transaction()))

    async def mark_completed(
        self,
        bucket: str,
        object_name: str,
        generation: str,
        report: ProcessedArtifactReport,
        processed_uri: str,
    ) -> None:
        doc_id = build_lock_doc_id(bucket, object_name, generation)
        now = datetime.now(timezone.utc).isoformat()
        self._client.collection(self._lock_collection).document(doc_id).set(
            {"status": "COMPLETED", "processed_uri": processed_uri, "updated_at_utc": now},
            merge=True,
        )
        self._client.collection(self._job_collection).document(report.job_id).set(
            {
                "status": "COMPLETED",
                "processing_path": report.processing_path,
                "processed_uri": processed_uri,
                "ot_write_policy": report.triage.ot_write_policy,
                "severity": report.triage.severity,
                "loto_required": report.triage.loto_required,
                "confidence": report.triage.confidence,
                "error_message": None,
                "finops": report.finops.model_dump(),
                "updated_at_utc": now,
            },
            merge=True,
        )

    async def mark_retrying(
        self,
        bucket: str,
        object_name: str,
        generation: str,
        job_id: str,
        error: str,
    ) -> None:
        doc_id = build_lock_doc_id(bucket, object_name, generation)
        now = datetime.now(timezone.utc).isoformat()
        self._client.collection(self._lock_collection).document(doc_id).set(
            {"status": "RETRYING", "last_error": error, "updated_at_utc": now},
            merge=True,
        )
        self._client.collection(self._job_collection).document(job_id).set(
            {"status": "RETRYING", "error_message": error, "updated_at_utc": now},
            merge=True,
        )

    async def mark_quarantined(
        self,
        bucket: str,
        object_name: str,
        generation: str,
        job_id: str,
        quarantine_uri: str,
        error: str,
    ) -> None:
        doc_id = build_lock_doc_id(bucket, object_name, generation)
        now = datetime.now(timezone.utc).isoformat()
        self._client.collection(self._lock_collection).document(doc_id).set(
            {"status": "QUARANTINED", "quarantine_uri": quarantine_uri, "error_message": error, "updated_at_utc": now},
            merge=True,
        )
        self._client.collection(self._job_collection).document(job_id).set(
            {
                "status": "QUARANTINED",
                "quarantine_uri": quarantine_uri,
                "error_message": error,
                "ot_write_policy": "read_only",
                "updated_at_utc": now,
            },
            merge=True,
        )
