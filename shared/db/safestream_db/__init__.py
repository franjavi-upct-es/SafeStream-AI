# shared/db/safestream_db/__init__.py
"""PostgreSQL schema, migrations and repositories for SafeStream AI.

Modules:
    settings    -- connection and role settings (environment `POSTGRES_*`)
    tables      -- SQLAlchemy Core table definitions (the migration target)
    results     -- `model_results` repository used by inference workers
    roles       -- least-privilege application role management
    cli         -- `safestream-db migrate | current | check`
    migrations/ -- Alembic environment and revisions
"""

__version__ = "0.1.0"
