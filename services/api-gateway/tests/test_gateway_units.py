# services/api-gateway/tests/test_gateway_units.py
"""Keys, the authenticator cache, rate limiting, review rules, media sniffing."""

import os
from datetime import timedelta
from uuid import uuid4

import fakeredis
import pytest
from pydantic import SecretStr, ValidationError

from api_gateway.auth import Authenticator, hash_key, new_key
from api_gateway.config import (
    EmbeddingServiceSettings,
    ExplainServiceSettings,
    GatewaySettings,
)
from api_gateway.keys import build_parser, parse_scopes, validate
from api_gateway.media import sniff_image, upload_key
from api_gateway.ratelimit import RateLimiter, headers
from api_gateway.reviews import check_review
from api_gateway.testing import InMemoryClients
from safestream_common.schemas import utcnow
from safestream_db.clients import ApiClientRecord

# -- settings -------------------------------------------------------------------------


def test_gateway_settings_split_and_check_origins() -> None:
    for name in list(os.environ):
        if name.startswith(("GATEWAY_", "EMBEDDING_", "EXPLAIN_")):
            os.environ.pop(name)
    os.environ["GATEWAY_HTTP_PORT"] = "8000"
    os.environ["GATEWAY_ALLOWED_ORIGINS"] = "http://a.test/, https://b.test"
    try:
        settings = GatewaySettings()  # type: ignore[call-arg]
        assert settings.allowed_origins == ("http://a.test", "https://b.test")
        os.environ["GATEWAY_ALLOWED_ORIGINS"] = "a.test"
        with pytest.raises(ValidationError, match="must start with"):
            GatewaySettings()  # type: ignore[call-arg]
    finally:
        os.environ.pop("GATEWAY_HTTP_PORT")
        os.environ.pop("GATEWAY_ALLOWED_ORIGINS")


def test_internal_endpoints_need_long_tokens_and_http_urls() -> None:
    with pytest.raises(ValidationError):
        EmbeddingServiceSettings(url="http://x", token=SecretStr("short"))
    with pytest.raises(ValidationError):
        ExplainServiceSettings(url="ftp://x", token=SecretStr("t" * 32))
    assert (
        ExplainServiceSettings(
            url="http://x", token=SecretStr("t" * 32)
        ).timeout_s
        == 15
    )


# -- keys and authentication -------------------------------------------------------------


def record(key: str, **overrides: object) -> ApiClientRecord:
    base: dict[str, object] = {
        "id": uuid4(),
        "name": "ui",
        "key_sha256": hash_key(key),
        "scopes": frozenset({"read"}),
        "role": None,
        "rate_limit_per_minute": 60,
        "created_at": utcnow(),
        "expires_at": None,
        "revoked_at": None,
    }
    return ApiClientRecord(**{**base, **overrides})  # type: ignore[arg-type]


def test_keys_are_long_random_and_prefixed() -> None:
    a, b = new_key(), new_key()
    assert a != b and a.startswith("ssk_") and len(a) > 40
    assert len(hash_key(a)) == 64


async def test_authenticator_caches_hits_and_misses_for_the_ttl() -> None:
    now = [0.0]
    clients = InMemoryClients()
    key = new_key()
    clients.add(record(key))
    auth = Authenticator(clients, ttl_s=30, clock=lambda: now[0])
    for _ in range(3):
        principal = await auth.authenticate(key)
        assert principal is not None and principal.name == "ui"
        assert await auth.authenticate("ssk_unknown") is None
    assert clients.lookups == 2
    now[0] = 31
    await auth.authenticate(key)
    assert clients.lookups == 3


@pytest.mark.parametrize("bad", [None, "", "x" * 300])
async def test_missing_or_oversized_keys_never_reach_the_database(
    bad: str | None,
) -> None:
    clients = InMemoryClients()
    assert await Authenticator(clients, ttl_s=0).authenticate(bad) is None
    assert clients.lookups == 0


async def test_expired_and_revoked_keys_are_refused() -> None:
    clients = InMemoryClients()
    expired, revoked = new_key(), new_key()
    clients.add(record(expired, expires_at=utcnow() - timedelta(seconds=1)))
    clients.add(record(revoked, name="r", revoked_at=utcnow()))
    auth = Authenticator(clients, ttl_s=0)
    assert await auth.authenticate(expired) is None
    assert await auth.authenticate(revoked) is None


async def test_admin_implies_every_scope() -> None:
    clients = InMemoryClients()
    key = new_key()
    clients.add(record(key, scopes=frozenset({"admin"}), role="admin"))
    principal = await Authenticator(clients, ttl_s=0).authenticate(key)
    assert principal is not None
    assert all(
        principal.allows(s) for s in ("ingest", "read", "audit", "admin")
    )


def test_cli_validates_scopes_and_roles() -> None:
    assert parse_scopes("read+audit") == {"read", "audit"}
    for bad in ("", "read+write", "+"):
        with pytest.raises(ValueError):
            parse_scopes(bad)
    validate(frozenset({"read", "audit"}), "auditor")
    validate(frozenset({"ingest"}), None)
    with pytest.raises(ValueError, match="audit scope needs"):
        validate(frozenset({"audit"}), None)
    with pytest.raises(ValueError, match="audit scope needs"):
        validate(frozenset({"audit"}), "viewer")
    args = build_parser().parse_args(
        ["create", "--name", "ui", "--scopes", "read", "--role", "viewer"]
    )
    assert (args.command, args.rate_limit, args.expires_days) == (
        "create",
        600,
        None,
    )
    with pytest.raises(SystemExit):
        build_parser().parse_args(
            ["create", "--name", "ui", "--scopes", "r", "--role", "god"]
        )


# -- rate limiting ----------------------------------------------------------------------


async def test_rate_limit_counts_per_client_per_window() -> None:
    now = [120.0]
    redis = fakeredis.FakeAsyncRedis(server=fakeredis.FakeServer())
    limiter = RateLimiter(
        redis, prefix="t", fail_open=True, clock=lambda: now[0]
    )
    verdicts = [await limiter.hit("a", 3) for _ in range(4)]
    assert [v.allowed for v in verdicts] == [True, True, True, False]
    assert [v.remaining for v in verdicts] == [2, 1, 0, 0]
    assert 1 <= verdicts[-1].reset_s <= 60
    assert headers(verdicts[-1])["Retry-After"] == str(verdicts[-1].reset_s)
    assert "Retry-After" not in headers(verdicts[0])
    assert (await limiter.hit("b", 3)).allowed  # other clients unaffected
    now[0] += 60  # next window
    assert (await limiter.hit("a", 3)).allowed


@pytest.mark.parametrize("fail_open", [True, False])
async def test_rate_limit_outage_follows_the_configured_policy(
    fail_open: bool,
) -> None:
    server = fakeredis.FakeServer()
    server.connected = False
    limiter = RateLimiter(
        fakeredis.FakeAsyncRedis(server=server),
        prefix="t",
        fail_open=fail_open,
    )
    verdict = await limiter.hit("a", 5)
    assert verdict.degraded and verdict.allowed is fail_open
    assert limiter.degraded_count == 1


# -- review rules -----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("role", "state", "action", "final", "status"),
    [
        ("auditor", "unreviewed", "confirm", None, None),
        ("auditor", "unreviewed", "escalate", None, None),
        ("auditor", "unreviewed", "overturn", "allow", None),
        ("auditor", "escalated", "confirm", None, 403),
        ("auditor", "confirmed", "overturn", "allow", 403),
        ("supervisor", "escalated", "confirm", None, None),
        ("supervisor", "escalated", "overturn", "allow", None),
        ("supervisor", "overturned", "overturn", "allow", None),
        ("supervisor", "unreviewed", "escalate", None, 422),
        ("admin", "confirmed", "confirm", None, None),
        ("viewer", "unreviewed", "confirm", None, 403),
        (None, "unreviewed", "confirm", None, 403),
        ("auditor", "unreviewed", "overturn", None, 422),
        ("auditor", "unreviewed", "overturn", "review_required", 422),
        ("auditor", "unreviewed", "overturn", "block", 422),  # already block
        ("auditor", "unreviewed", "confirm", "allow", 422),
    ],
)
def test_review_rules(
    role: str | None,
    state: str,
    action: str,
    final: str | None,
    status: int | None,
) -> None:
    refusal = check_review(
        role=role,
        state=state,
        action=action,  # type: ignore[arg-type]
        final_decision=final,
        effective_decision="block",
    )
    assert (refusal.status if refusal else None) == status


# -- media ---------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("data", "expected"),
    [
        (b"\x89PNG\r\n\x1a\n" + b"0" * 10, ("image/png", "png")),
        (b"\xff\xd8\xff\xe0" + b"0" * 10, ("image/jpeg", "jpg")),
        (b"GIF89a" + b"0" * 10, ("image/gif", "gif")),
        (b"RIFF\x00\x00\x00\x00WEBPVP8 ", ("image/webp", "webp")),
        (b"XXXX\x00\x00\x00\x00WEBPVP8 ", None),
        (b"<svg xmlns=", None),
        (b"", None),
    ],
)
def test_images_are_recognised_by_their_bytes(
    data: bytes, expected: tuple[str, str] | None
) -> None:
    assert sniff_image(data) == expected


def test_upload_keys_live_under_the_api_prefix() -> None:
    cid = uuid4()
    assert upload_key(cid, 2, "png") == f"api/{cid}/2.png"


@pytest.mark.parametrize("role", ["auditor", "supervisor"])
def test_review_required_is_resolved_not_confirmed(role: str) -> None:
    def check(action: str, final: str | None) -> int | None:
        refusal = check_review(
            role=role,
            state="unreviewed",
            action=action,  # type: ignore[arg-type]
            final_decision=final,
            effective_decision="review_required",
        )
        return refusal.status if refusal else None

    assert check("confirm", None) == 422
    assert check("overturn", "allow") is None
    assert check("overturn", "block") is None
