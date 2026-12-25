# services/api-gateway/api_gateway/auth.py
"""API keys, scopes and reviewer roles (ARCHITECTURE.md section 8, ADR-0017).

Clients live in the `api_clients` table; only the SHA-256 of each key is
stored. Keys are random 256-bit tokens (`make api-key`), so a fast hash is
enough: there is nothing to brute-force that a slow hash would protect.
Clients send the key in the `X-API-Key` header (REST) or in the first
WebSocket message.

Scopes say what a client may call: `ingest`, `read`, `audit`, `admin`
(`admin` implies every scope). A client with a role is a person using the
UI; the role decides which reviews they may make (api_gateway.reviews).
"""

import hashlib
import secrets
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal, Protocol, get_args
from uuid import UUID

from safestream_common.schemas import utcnow
from safestream_db.clients import ApiClientRecord

Scope = Literal["ingest", "read", "audit", "admin"]
Role = Literal["viewer", "auditor", "supervisor", "admin"]
SCOPES: frozenset[str] = frozenset(get_args(Scope))
ROLES: frozenset[str] = frozenset(get_args(Role))
KEY_PREFIX = "ssk_"
MAX_KEY_CHARS = 256


@dataclass(frozen=True, slots=True)
class Principal:
    """An authenticated caller."""

    id: UUID
    name: str
    scopes: frozenset[str]
    role: str | None
    rate_limit_per_minute: int

    def allows(self, scope: Scope) -> bool:
        return scope in self.scopes or "admin" in self.scopes

    @classmethod
    def of(cls, record: ApiClientRecord) -> "Principal":
        return cls(
            id=record.id,
            name=record.name,
            scopes=record.scopes,
            role=record.role,
            rate_limit_per_minute=record.rate_limit_per_minute,
        )


class ClientLookup(Protocol):
    async def find_by_hash(
        self, key_sha256: str
    ) -> ApiClientRecord | None: ...


def hash_key(key: str) -> str:
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def new_key() -> str:
    return KEY_PREFIX + secrets.token_urlsafe(32)


class Authenticator:
    """Resolve API keys to principals, with a short positive/negative cache.

    The cache bounds database load per key and per bad key; its TTL is also
    the longest time a revoked or expired key keeps working.
    """

    def __init__(
        self,
        clients: ClientLookup,
        *,
        ttl_s: float,
        max_entries: int = 10_000,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._clients = clients
        self._ttl_s = ttl_s
        self._max_entries = max_entries
        self._clock = clock
        self._cache: dict[str, tuple[float, ApiClientRecord | None]] = {}

    async def authenticate(self, key: str | None) -> Principal | None:
        if not key or len(key) > MAX_KEY_CHARS:
            return None
        digest = hash_key(key)
        now = self._clock()
        cached = self._cache.get(digest)
        if cached is not None and cached[0] > now:
            record = cached[1]
        else:
            record = await self._clients.find_by_hash(digest)
            if self._ttl_s > 0:
                if len(self._cache) >= self._max_entries:
                    self._cache.clear()
                self._cache[digest] = (now + self._ttl_s, record)
        if record is None or not record.active(utcnow()):
            return None
        return Principal.of(record)
