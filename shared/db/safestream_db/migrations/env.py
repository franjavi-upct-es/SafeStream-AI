# shared/db/safestream_db/migrations/env.py
"""Alembic environment.

Migrations run through `safestream-db migrate`, which opens the connection and
passes it in `config.attributes["connection"]`, so this environment never
builds its own engine or reads a URL from a file (rule 1).
"""

from alembic import context

from safestream_db.tables import metadata

config = context.config
connection = config.attributes.get("connection")
if connection is None:
    raise RuntimeError(
        "Run migrations with `safestream-db migrate`; it provides the connections."
    )

context.configure(
    connection=connection,
    target_metadata=metadata,
    compare_type=True,
    compare_server_default=True,
    transaction_per_migration=True,
)
with context.begin_transaction():
    context.run_migrations()
