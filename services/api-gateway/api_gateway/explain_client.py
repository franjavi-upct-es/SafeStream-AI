# services/api-gateway/api_gateway/explain_client.py
"""Client for nlp-worker's internal `POST /v1/explain` (word highlighting).

Explanations are deterministic for a given text, category and model, so
they are cached in Redis (`<prefix>:explain:<sha256>`) for a day.
"""

import hashlib
import json
from typing import Any, Protocol

import httpx
from opentelemetry import propagate

from safestream_common.logging import get_logger

_log = get_logger(__name__)


class ExplainUnavailable(RuntimeError):
    """The nlp-worker is down, loading, busy or answered unexpectedly."""


class Cache(Protocol):
    async def get(self, key: str) -> bytes | None: ...

    async def set(self, key: str, value: bytes, *, ttl_s: int) -> None: ...


class RedisCache:
    def __init__(self, client: Any, prefix: str) -> None:
        self._client = client
        self._prefix = prefix

    async def get(self, key: str) -> bytes | None:
        try:
            value = await self._client.get(f"{self._prefix}:{key}")
        except Exception:
            _log.warning("cache_get_failed", exc_info=True)
            return None
        return bytes(value) if value is not None else None

    async def set(self, key: str, value: bytes, *, ttl_s: int) -> None:
        try:
            await self._client.set(f"{self._prefix}:{key}", value, ex=ttl_s)
        except Exception:
            _log.warning("cache_set_failed", exc_info=True)


class ExplainClient:
    def __init__(
        self,
        client: httpx.AsyncClient,
        token: str,
        *,
        cache: Cache | None = None,
        cache_ttl_s: int = 86_400,
    ) -> None:
        self._client = client
        self._headers = {"Authorization": f"Bearer {token}"}
        self._cache = cache
        self._ttl_s = cache_ttl_s

    @staticmethod
    def cache_key(text: str, category: str | None, model_version: str) -> str:
        raw = json.dumps([text, category, model_version]).encode()
        return "explain:" + hashlib.sha256(raw).hexdigest()

    async def explain(
        self, text: str, *, category: str | None, model_version: str
    ) -> dict[str, Any]:
        key = self.cache_key(text, category, model_version)
        if self._cache is not None and self._ttl_s > 0:
            cache = await self._cache.get(key)
            if cache is not None:
                result: dict[str, Any] = json.loads(cache)
                return result
        headers = dict(self._headers)
        propagate.inject(headers)
        body: dict[str, Any] = {"text": text}
        if category is not None:
            body["category"] = category
        try:
            response = await self._client.post(
                "/v1/explain", json=body, headers=headers
            )
        except httpx.HTTPError as exc:
            raise ExplainUnavailable(f"nlp-worker unreachable: {exc}") from exc
        if response.status_code != 200:
            raise ExplainUnavailable(
                f"nlp-worker answered {response.status_code}"
            )
        result = response.json()
        if not isinstance(result, dict) or "spans" not in result:
            raise ExplainUnavailable("malformed explanation")
        # Only cache what the current model produced.
        if (
            self._cache is not None
            and self._ttl_s > 0
            and result.get("model", {}).get("version") == model_version
        ):
            await self._cache.set(
                key, json.dumps(result).encode(), ttl_s=self._ttl_s
            )
        return result

    async def close(self) -> None:
        await self._client.aclose()
