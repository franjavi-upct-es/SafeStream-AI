# services/api-gateway/api_gateway/keys.py
"""Manage API clients in PostgreSQL (`make api-key`, `make api-keys`).

    python -m api_gateway.keys create --name ui-fran --scopes read+audit \\
        --role auditor [--rate-limit 600] [--expires-days 90]
    python -m api_gateway.keys list
    python -m api_gateway.keys revoke --name ui-fran

`create` prints the key once: give it to its owner and store it nowhere
else. Uses the POSTGRES_* settings (the application role suffices).
"""

import argparse
import asyncio
import json
import sys
from datetime import timedelta

from api_gateway.auth import ROLES, SCOPES, hash_key, new_key
from safestream_common.schemas import utcnow
from safestream_db.clients import ApiClientRepository, ClientExists
from safestream_db.results import create_engine
from safestream_db.settings import DatabaseSettings

DEFAULT_RATE_LIMIT = 600


def parse_scopes(raw: str) -> frozenset[str]:
    scopes = frozenset(s for s in raw.split("+") if s)
    if not scopes or not scopes <= SCOPES:
        raise ValueError(
            f"scopes must be '+'-separated, among {sorted(SCOPES)}"
        )
    return scopes


def validate(scopes: frozenset[str], role: str | None) -> None:
    if role is not None and role not in ROLES:
        raise ValueError(f"role must be one of {sorted(ROLES)}")
    if "audit" in scopes and role not in ("auditor", "supervisor", "admin"):
        raise ValueError(
            "the audit scope needs role auditor, supervisor or admin"
        )


async def _run(args: argparse.Namespace, settings: DatabaseSettings) -> int:
    engine = create_engine(settings)
    repo = ApiClientRepository(engine)
    try:
        if args.command == "create":
            scopes = parse_scopes(args.scopes)
            validate(scopes, args.role)
            key = new_key()
            expires = (
                utcnow() + timedelta(days=args.expires_days)
                if args.expires_days
                else None
            )
            try:
                client = await repo.create(
                    name=args.name,
                    key_sha256=hash_key(key),
                    scopes=scopes,
                    role=args.role,
                    rate_limit_per_minute=args.rate_limit,
                    expires_at=expires,
                )
            except ClientExists as exc:
                print(f"error: {exc}", file=sys.stderr)
                return 1
            print(f"client: {client.name} ({client.id})")
            print(
                f"scopes: {'+'.join(sorted(client.scopes))}  "
                f"role: {client.role}"
            )
            print(f"key:    {key}")
            print("Store the key now: it cannot be shown again.")
            return 0
        if args.command == "list":
            now = utcnow()
            for c in await repo.list():
                print(
                    json.dumps(
                        {
                            "name": c.name,
                            "id": str(c.id),
                            "scopes": sorted(c.scopes),
                            "role": c.role,
                            "rate_limit_per_minute": c.rate_limit_per_minute,
                            "active": c.active(now),
                            "expires_at": c.expires_at.isoformat()
                            if c.expires_at
                            else None,
                        }
                    )
                )
            return 0
        if await repo.revoke(args.name):
            print(f"revoked {args.name}")
            return 0
        print(f"error: no active client named {args.name!r}", file=sys.stderr)
        return 1
    finally:
        await engine.dispose()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m api_gateway.keys")
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser(
        "create", help="create a client and print its key"
    )
    create.add_argument(
        "--name", required=True, help="e.g. ui-fran or crm-ingest"
    )
    create.add_argument(
        "--scopes",
        required=True,
        help=f"'+'-separated: {'+'.join(sorted(SCOPES))}",
    )
    create.add_argument("--role", choices=sorted(ROLES), default=None)
    create.add_argument("--rate-limit", type=int, default=DEFAULT_RATE_LIMIT)
    create.add_argument("--expires-days", type=int, default=None)
    commands.add_parser("list", help="list clients (never keys)")
    revoke = commands.add_parser("revoke", help="revoke a client now")
    revoke.add_argument("--name", required=True)
    return parser


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    if args.command == "create":
        try:
            validate(parse_scopes(args.scopes), args.role)
        except ValueError as exc:
            raise SystemExit(f"error: {exc}") from exc
    settings = DatabaseSettings()  # type: ignore[call-arg]
    raise SystemExit(asyncio.run(_run(args, settings)))


if __name__ == "__main__":
    main()
