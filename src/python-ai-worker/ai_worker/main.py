from __future__ import annotations

import asyncio
import logging

from ai_worker.config import WorkerSettings
from ai_worker.gemini_client import GeminiMultimodalClient, MockGeminiMultimodalClient
from ai_worker.prefilter import DeterministicPreFilter
from ai_worker.secrets import GeminiApiKeyProvider
from ai_worker.stores import (
    FirestoreIdempotencyJobStore,
    GcsObjectStore,
    InMemoryEventPublisher,
    InMemoryIdempotencyJobStore,
    InMemoryObjectStore,
    PubSubEventPublisher,
)
from ai_worker.worker import ArtifactWorker, DLQQuarantineHandler

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
logger = logging.getLogger("scada.ai.worker")


def build_runtime_components(settings: WorkerSettings) -> tuple[ArtifactWorker, DLQQuarantineHandler, GeminiApiKeyProvider]:
    key_provider = GeminiApiKeyProvider(
        project_id=settings.gcp_project_id,
        secret_name=settings.gemini_secret_name,
        mock_mode=settings.worker_mock_mode,
        mock_key=settings.gemini_api_key_mock,
    )
    # Load Gemini API key ONCE at startup and cache in memory
    key_provider.load_at_startup()
    logger.info(
        "Loaded %s once at startup (mock_mode=%s, fetch_count=%d).",
        settings.gemini_secret_name,
        settings.worker_mock_mode,
        key_provider.fetch_count,
    )

    prefilter = DeterministicPreFilter(settings)

    if settings.worker_mock_mode:
        store = InMemoryIdempotencyJobStore()
        storage = InMemoryObjectStore()
        publisher = InMemoryEventPublisher()
        multimodal = MockGeminiMultimodalClient(
            key_provider=key_provider,
            model=settings.gemini_model,
            max_schema_retries=settings.max_schema_retries,
        )
    else:
        store = FirestoreIdempotencyJobStore(project_id=settings.gcp_project_id)
        storage = GcsObjectStore()
        publisher = PubSubEventPublisher(project_id=settings.gcp_project_id)
        multimodal = GeminiMultimodalClient(
            key_provider=key_provider,
            model=settings.gemini_model,
            max_schema_retries=settings.max_schema_retries,
        )

    worker = ArtifactWorker(
        settings=settings,
        store=store,
        storage=storage,
        publisher=publisher,
        prefilter=prefilter,
        multimodal_client=multimodal,
    )
    dlq_handler = DLQQuarantineHandler(store=store, storage=storage)
    return worker, dlq_handler, key_provider


def run_pubsub_pull_loop() -> None:
    settings = WorkerSettings()
    worker, dlq_handler, _ = build_runtime_components(settings)

    if settings.worker_mock_mode:
        logger.info("Worker initialized in WORKER_MOCK_MODE=true. Use scripts/verify_pipeline_mock.py for offline drills.")
        return

    from google.cloud import pubsub_v1

    subscriber = pubsub_v1.SubscriberClient()
    worker_sub = subscriber.subscription_path(settings.gcp_project_id, settings.pubsub_subscription_id)
    dlq_sub = subscriber.subscription_path(settings.gcp_project_id, settings.pubsub_dlq_subscription_id)

    loop = asyncio.new_event_loop()

    def on_worker_message(msg: pubsub_v1.subscriber.message.Message) -> None:
        outcome = loop.run_until_complete(worker.process_message(msg))
        logger.info("Worker processed job=%s status=%s path=%s", outcome.job_id, outcome.status, outcome.processing_path)

    def on_dlq_message(msg: pubsub_v1.subscriber.message.Message) -> None:
        outcome = loop.run_until_complete(dlq_handler.handle_dlq_message(msg))
        logger.warning("DLQ quarantined job=%s uri=%s", outcome.job_id, outcome.quarantine_uri)

    f1 = subscriber.subscribe(worker_sub, callback=on_worker_message)
    f2 = subscriber.subscribe(dlq_sub, callback=on_dlq_message)
    logger.info("Listening on %s and %s ...", worker_sub, dlq_sub)

    try:
        f1.result()
    except KeyboardInterrupt:
        f1.cancel()
        f2.cancel()
        subscriber.close()


if __name__ == "__main__":
    run_pubsub_pull_loop()
