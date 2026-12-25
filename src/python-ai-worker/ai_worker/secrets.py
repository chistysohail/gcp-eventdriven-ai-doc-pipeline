from __future__ import annotations

import os
from typing import Protocol


class SecretBackend(Protocol):
    def access_latest_secret(self, project_id: str, secret_name: str) -> str: ...


class GcpSecretManagerBackend:
    """Fetches secret payloads via Google Cloud Secret Manager API."""

    def access_latest_secret(self, project_id: str, secret_name: str) -> str:
        from google.cloud import secretmanager  # lazy import for offline CI speed

        client = secretmanager.SecretManagerServiceClient()
        resource_name = f"projects/{project_id}/secrets/{secret_name}/versions/latest"
        response = client.access_secret_version(request={"name": resource_name})
        return response.payload.data.decode("utf-8").strip()


class GeminiApiKeyProvider:
    """
    Loads `gemini-api-key` ONCE at worker startup from Secret Manager and caches it in memory.
    Falls back cleanly to env/mock value when running in offline CI or mock mode.
    """

    def __init__(
        self,
        project_id: str,
        secret_name: str = "gemini-api-key",
        mock_mode: bool = True,
        mock_key: str | None = None,
        backend: SecretBackend | None = None,
    ) -> None:
        self._project_id = project_id
        self._secret_name = secret_name
        self._mock_mode = mock_mode
        self._mock_key = mock_key
        self._backend = backend
        self._cached_key: str | None = None
        self.fetch_count: int = 0

    def load_at_startup(self) -> str:
        """Load secret once and cache in memory; subsequent calls return cached value."""
        if self._cached_key is not None:
            return self._cached_key

        if self._backend is not None:
            self.fetch_count += 1
            value = self._backend.access_latest_secret(self._project_id, self._secret_name)
            if not value:
                raise RuntimeError(f"Secret '{self._secret_name}' returned empty payload.")
            self._cached_key = value
            return self._cached_key

        if self._mock_mode:
            self.fetch_count += 1
            self._cached_key = (
                self._mock_key
                or os.environ.get("GEMINI_API_KEY_MOCK")
                or os.environ.get("GEMINI_API_KEY")
                or "mock-offline-gemini-key"
            )
            return self._cached_key

        # Live GCP mode: pull from Secret Manager once
        self.fetch_count += 1
        try:
            backend = GcpSecretManagerBackend()
            self._cached_key = backend.access_latest_secret(self._project_id, self._secret_name)
        except Exception as exc:
            env_fallback = os.environ.get("GEMINI_API_KEY")
            if env_fallback:
                self._cached_key = env_fallback.strip()
            else:
                raise RuntimeError(
                    f"Failed to load secret '{self._secret_name}' from Secret Manager: {exc}"
                ) from exc

        return self._cached_key

    def get_api_key(self) -> str:
        return self.load_at_startup()
