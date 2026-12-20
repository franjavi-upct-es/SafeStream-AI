# services/api-gateway/api_gateway/auth.py
"""Static API keys with scopes (ARCHITECTURE.md section 8, ADR-0016).

Keys are never stored, only their SHA-256: the environment carries entries

    <client name>:<scope>[+<scope>...]:<sha256 hex of the key>

separated by commas, e.g. `ui:read:9f86d0...,ops:read+admin:2c26b4...`.
Clients send the key in the `X-API-Key` header. Keys are random 256-bit
tokens (`python -m api_gateway.keys`), so a fast hash is enough: there is
nothing to brute-force that a slow hash would protect.

A database-backed `api_clients` table with rotation replaces this in Phase 4.
"""

import hashlib
import hmac
import re
import secrets
from dataclasses import dataclass
from typing import Literal, get_args

Scope = Literal["ingest", "read", "audit", "admin"]
SCOPES: frozenset[str] = frozenset(get_args(Scope))
_NAME = re.compile(r"^[a-z][a-z0-9_-]{0,63}$")
_HASH = re.compile(r"^[0-9a-f]{64}$")
KEY_PREFIX = "ssk_"


@dataclass(frozen=True, slots=True)
class ApiClient:
    name: str
    scopes: frozenset[str]
    key_sha256: str


def hash_key(key: str) -> str:
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def new_key() -> str:
    return KEY_PREFIX + secrets.token_urlsafe(32)


def parse_clients(raw: str) -> tuple[ApiClient, ...]:
    clients: list[ApiClient] = []
    for position, entry in enumerate(e.strip() for e in raw.split(",")):
        if not entry:
            continue
        parts = entry.split(":")
        if len(parts) != 3:
            raise ValueError(
                f"API key entry {position}: expected name:scopes:sha256"
            )
        name, scopes_raw, digest = parts
        scopes = frozenset(s for s in scopes_raw.split("+") if s)
        if not _NAME.match(name):
            raise ValueError(
                f"API key entry {position}: invalid client name {name!r}"
            )
        if not scopes or not scopes <= SCOPES:
            raise ValueError(
                f"API key entry {name!r}: scopes must be among {sorted(SCOPES)}"
            )
        if not _HASH.match(digest):
            raise ValueError(
                f"API key entry {name!r}: expected a lowercase sha256 hex"
            )
        clients.append(ApiClient(name=name, scopes=scopes, key_sha256=digest))
    names = [c.name for c in clients]
    if len(set(names)) != len(names):
        raise ValueError("API key client names must be unique")
    digests = [c.key_sha256 for c in clients]
    if len(set(digests)) != len(digests):
        raise ValueError("each API key must belong to exactly one client")
    return tuple(clients)


class KeyRing:
    def __init__(self, clients: tuple[ApiClient, ...]) -> None:
        self._clients = clients

    def __len__(self) -> int:
        return len(self._clients)

    def authenticate(self, key: str | None) -> ApiClient | None:
        """The client owning `key`, or None. Compares every entry in
        constant time so timing does not reveal how many keys exist or
        which one nearly matched."""
        if not key:
            return None
        digest = hash_key(key).encode()
        found: ApiClient | None = None
        for client in self._clients:
            if hmac.compare_digest(digest, client.key_sha256.encode()):
                found = client
        return found
