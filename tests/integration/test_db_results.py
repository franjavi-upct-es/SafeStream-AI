# tests/integration/test_db_results.py
"""safestream-db against a real PostgreSQL (the Compose `postgres` service).

    make up && make smoke

Runs with the owner credentials from `.env`, in a scratch database created and
dropped by the fixture, so the stack's data is never touched.
"""

import asyncio
import json
import os
import uuid
from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine

from safestream_common.schemas import (
    ContentEvent,
    ModelRef,
    ModelResult,
    utcnow,
)
from safestream_db.cli import check, current, migrate
from safestream_db.results import PostgresResultRepository, create_engine
from safestream_db.roles import SERVICE_GRANTS, role_name
from safestream_db.settings import (
    DatabaseSettings,
    RetentionSettings,
    RoleSettings,
)

pytestmark = pytest.mark.integration


def env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        pytest.skip(f"{name} is not set; run through `make smoke`")
    return value


@pytest.fixture(scope="module")
def owner() -> Iterator[DatabaseSettings]:
    """Owner credentials for a scratch database, dropped afterwards."""
    base = DatabaseSettings(
        host=env("HOST_BIND_ADDRESS"),
        port=int(env("POSTGRES_HOST_PORT")),
        db=env("POSTGRES_DB"),
        user=env("POSTGRES_USER"),
        password=env("POSTGRES_PASSWORD"),  # type: ignore[arg-type]
    )
    scratch = f"it_{uuid.uuid4().hex[:12]}"

    async def admin(sql: str) -> None:
        engine = create_async_engine(base.url(), isolation_level="AUTOCOMMIT")
        async with engine.connect() as conn:
            await conn.execute(text(sql))
        await engine.dispose()

    asyncio.run(admin(f'CREATE DATABASE "{scratch}"'))
    yield base.model_copy(update={"db": scratch})
    asyncio.run(admin(f'DROP DATABASE "{scratch}" WITH (FORCE)'))


@pytest.fixture(scope="module")
def roles() -> RoleSettings:
    """The stack's own passwords: roles belong to the server, not to a
    database, so migrating the scratch one must leave them as they are."""
    return RoleSettings()  # type: ignore[call-arg]


RETENTION = RetentionSettings(content_days=30, review_days=184)


@pytest.fixture(scope="module")
def app_settings(
    owner: DatabaseSettings, roles: RoleSettings
) -> DatabaseSettings:
    """The migrated scratch database, as its owner.

    Repository tests use it for everything; what each service's role may do is
    tested on its own below.
    """
    env("POSTGRES_ROLE_PASSWORD_NLP_WORKER")
    assert asyncio.run(migrate(owner, roles, RETENTION)) == "0004"
    return owner


def as_service(
    owner: DatabaseSettings, roles: RoleSettings, service: str
) -> DatabaseSettings:
    return owner.model_copy(
        update={
            "user": role_name(service),
            "password": getattr(roles, service),
        }
    )


def result_for(event: ContentEvent, **overrides: object) -> ModelResult:
    base: dict[str, object] = {
        "event_id": uuid.uuid4(),
        "content_id": event.content_id,
        "source_event_id": event.event_id,
        "idempotency_key": event.idempotency_key,
        "worker": "nlp",
        "model": ModelRef(name="toxic-bert", version="4d6c22e"),
        "produced_at": utcnow(),
        "latency_ms": 10.0,
        "scores": {"toxic": 0.2},
    }
    return ModelResult(**{**base, **overrides})  # type: ignore[arg-type]


def test_migrate_is_idempotent_and_schema_matches_models(
    owner: DatabaseSettings,
    roles: RoleSettings,
    app_settings: DatabaseSettings,
) -> None:
    assert asyncio.run(migrate(owner, roles, RETENTION)) == "0004"
    assert asyncio.run(current(owner)) == "0004"
    assert asyncio.run(check(owner)) == []


def test_save_find_and_deduplicate(app_settings: DatabaseSettings) -> None:
    async def scenario() -> None:
        engine = create_engine(app_settings)
        repo = PostgresResultRepository(engine)
        event = ContentEvent.new_text("hello", source="api")
        first = result_for(event)

        stored, created = await repo.save(
            first, source_occurred_at=event.occurred_at
        )
        assert created and stored == first
        assert await repo.find(event.idempotency_key, "nlp") == first
        assert await repo.find(event.idempotency_key, "cv") is None

        again, created = await repo.save(
            result_for(event), source_occurred_at=event.occurred_at
        )
        assert not created
        assert again == first  # the original row wins
        assert await repo.ping()
        await engine.dispose()

    asyncio.run(scenario())


def test_concurrent_saves_store_exactly_one_row(
    app_settings: DatabaseSettings,
) -> None:
    async def scenario() -> None:
        engine = create_engine(app_settings)
        repo = PostgresResultRepository(engine)
        event = ContentEvent.new_text("race", source="api")
        outcomes = await asyncio.gather(
            *(
                repo.save(
                    result_for(event), source_occurred_at=event.occurred_at
                )
                for _ in range(8)
            )
        )
        assert sum(created for _, created in outcomes) == 1
        assert len({stored.event_id for stored, _ in outcomes}) == 1
        await engine.dispose()

    asyncio.run(scenario())


async def actual_grants(
    owner: DatabaseSettings,
) -> dict[str, dict[str, set[str]]]:
    """role -> table -> privileges, as PostgreSQL reports them."""
    engine = create_async_engine(owner.url())
    out: dict[str, dict[str, set[str]]] = {}
    async with engine.connect() as conn:
        rows = await conn.execute(
            text(
                "SELECT grantee, table_name, privilege_type"
                " FROM information_schema.role_table_grants"
                " WHERE table_schema = 'public'"
                " AND grantee LIKE 'safestream\\_%'"
            )
        )
        for grantee, table, privilege in rows:
            out.setdefault(grantee, {}).setdefault(table, set()).add(privilege)
    await engine.dispose()
    return out


def test_role_privileges_are_exactly_the_documented_ones(
    owner: DatabaseSettings, app_settings: DatabaseSettings
) -> None:
    assert asyncio.run(actual_grants(owner)) == {
        role_name(service): {t: set(p) for t, p in grants.tables.items()}
        for service, grants in SERVICE_GRANTS.items()
    }


@pytest.mark.parametrize(
    ("service", "statement"),
    [
        ("nlp_worker", "UPDATE model_results SET latency_ms = 0"),
        ("nlp_worker", "DELETE FROM model_results"),
        ("nlp_worker", "CREATE TABLE sneaky (id int)"),
        ("nlp_worker", "SELECT * FROM decisions"),
        ("cv_worker", "SELECT * FROM content_events"),
        ("embedding_worker", "INSERT INTO decisions DEFAULT VALUES"),
        ("decision_engine", "UPDATE decisions SET decision = 'allow'"),
        ("decision_engine", "DELETE FROM decisions"),
        ("decision_engine", "UPDATE policy_versions SET policy = '{}'"),
        ("decision_engine", "TRUNCATE pending_decisions"),
        ("decision_engine", "UPDATE content_events SET text = 'x'"),
        ("decision_engine", "SELECT * FROM ground_truth"),
        ("api_gateway", "INSERT INTO decisions DEFAULT VALUES"),
        ("api_gateway", "UPDATE audit_reviews SET note = 'x'"),
        ("api_gateway", "DELETE FROM audit_reviews"),
        ("api_gateway", "UPDATE api_clients SET scopes = ARRAY['admin']"),
        ("api_gateway", "UPDATE api_clients SET revoked_at = NULL, name = 'x'"),
        ("api_gateway", "SELECT * FROM purge_expired()"),
        ("mlops_worker", "SELECT text FROM content_events"),
        ("mlops_worker", "DELETE FROM content_events"),
        ("mlops_worker", "UPDATE retention_policy SET content_days = 1"),
        ("mlops_worker", "SELECT * FROM api_clients"),
    ],
)
def test_services_cannot_step_outside_their_role(
    owner: DatabaseSettings,
    roles: RoleSettings,
    app_settings: DatabaseSettings,
    service: str,
    statement: str,
) -> None:
    async def scenario() -> None:
        engine = create_engine(as_service(owner, roles, service))
        with pytest.raises(DBAPIError, match="permission denied"):
            async with engine.begin() as conn:
                await conn.execute(text(statement))
        await engine.dispose()

    asyncio.run(scenario())


def test_services_can_do_their_own_work(
    owner: DatabaseSettings,
    roles: RoleSettings,
    app_settings: DatabaseSettings,
) -> None:
    async def scenario() -> None:
        event = ContentEvent.new_text("by role", source="api")
        worker = create_engine(as_service(owner, roles, "nlp_worker"))
        _, created = await PostgresResultRepository(worker).save(
            result_for(event), source_occurred_at=event.occurred_at
        )
        assert created
        await worker.dispose()

        for service, statement in (
            (
                "decision_engine",
                "UPDATE pending_decisions SET deadline_at = now()",
            ),
            ("decision_engine", "DELETE FROM pending_decisions WHERE false"),
            (
                "api_gateway",
                "UPDATE api_clients SET revoked_at = now() WHERE false",
            ),
            (
                "mlops_worker",
                "SELECT idempotency_key, text_length FROM content_events",
            ),
        ):
            engine = create_engine(as_service(owner, roles, service))
            async with engine.begin() as conn:
                await conn.execute(text(statement))
            await engine.dispose()

    asyncio.run(scenario())


def test_database_rejects_output_that_contradicts_the_worker(
    app_settings: DatabaseSettings,
) -> None:
    async def scenario() -> None:
        engine = create_engine(app_settings)
        with pytest.raises(
            DBAPIError,
            match=r"constraint \"ck_model_results_output_matches_worker\"",
        ):
            async with engine.begin() as conn:
                await conn.execute(
                    text(
                        "INSERT INTO model_results (event_id, content_id, source_event_id,"
                        " idempotency_key, worker, model_name, model_version, scores,"
                        " neighbours, latency_ms, source_occurred_at, produced_at,"
                        " schema_version) VALUES (gen_random_uuid(), gen_random_uuid(),"
                        " gen_random_uuid(), 'k', 'nlp', 'm', '1', NULL, NULL, 1, now(),"
                        " now(), '1.0')"
                    )
                )
        await engine.dispose()

    asyncio.run(scenario())


# -- Phase 3: policies, decisions, pending ---------------------------------------


def make_decision(
    event: ContentEvent, policy_version: str, **overrides: object
) -> Any:
    from safestream_common.schemas import Decision

    base: dict[str, object] = {
        "event_id": uuid.uuid4(),
        "content_id": event.content_id,
        "idempotency_key": event.idempotency_key,
        "decision": "allow",
        "reason": "threshold",
        "category": "toxic",
        "score": 0.1,
        "scores": {"toxic": 0.1},
        "thresholds": {"review": 0.35, "block": 0.75},
        "policy_version": policy_version,
        "model_versions": [{"worker": "nlp", "name": "m", "version": "1"}],
        "missing_workers": [],
        "decided_at": utcnow(),
    }
    return Decision.model_validate_json(
        json.dumps({**base, **overrides}, default=str)
    )


def test_policies_are_registered_once_and_never_silently_changed(
    app_settings: DatabaseSettings,
) -> None:
    from safestream_db.decisions import PolicyConflict, PolicyRepository

    async def scenario() -> None:
        engine = create_engine(app_settings)
        repo = PolicyRepository(engine)
        version = f"it-{uuid.uuid4().hex[:8]}"
        first, created = await repo.register(version, "a" * 64, {"v": 1})
        assert created and first.policy == {"v": 1}
        again, created = await repo.register(version, "a" * 64, {"v": 1})
        assert not created and again.registered_at == first.registered_at
        with pytest.raises(PolicyConflict, match="bump `version`"):
            await repo.register(version, "b" * 64, {"v": 2})
        await engine.dispose()

    asyncio.run(scenario())


def test_decisions_are_stored_once_and_reference_a_policy(
    app_settings: DatabaseSettings,
) -> None:
    from safestream_db.decisions import DecisionRepository, PolicyRepository

    async def scenario() -> None:
        engine = create_engine(app_settings)
        version = f"it-{uuid.uuid4().hex[:8]}"
        await PolicyRepository(engine).register(version, "c" * 64, {})
        repo = DecisionRepository(engine)
        event = ContentEvent.new_text("decide me", source="api")
        first = make_decision(event, version)

        stored, created = await repo.save(first)
        assert created and stored == first
        again, created = await repo.save(
            make_decision(event, version, decision="block")
        )
        assert not created and again == first
        assert await repo.find(event.idempotency_key) == first

        with pytest.raises(DBAPIError, match="fk_decisions_policy_version"):
            await repo.save(
                make_decision(
                    ContentEvent.new_text("x", source="api"), "unknown"
                )
            )
        await engine.dispose()

    asyncio.run(scenario())


def test_pending_rows_are_tracked_once_and_claimed_with_a_lease(
    app_settings: DatabaseSettings,
) -> None:
    from safestream_db.decisions import PendingRepository

    async def scenario() -> None:
        engine = create_engine(app_settings)
        repo = PendingRepository(engine)
        events = [
            ContentEvent.new_text(f"p{i}", source="api") for i in range(6)
        ]
        for event in events:
            first = await repo.track(
                event.idempotency_key, event.content_id, "text", timedelta(0)
            )
            again = await repo.track(
                event.idempotency_key,
                event.content_id,
                "text",
                timedelta(hours=1),
            )
            assert again.deadline_at == first.deadline_at  # tracking is a no-op

        mine = {e.idempotency_key for e in events}
        # Two replicas claim concurrently: disjoint sets covering everything.
        a, b = await asyncio.gather(
            repo.claim_expired(limit=1000, lease=timedelta(seconds=30)),
            repo.claim_expired(limit=1000, lease=timedelta(seconds=30)),
        )
        claimed_a = {p.idempotency_key for p in a} & mine
        claimed_b = {p.idempotency_key for p in b} & mine
        assert not claimed_a & claimed_b
        assert claimed_a | claimed_b == mine
        # The lease keeps them away until it expires.
        later = await repo.claim_expired(
            limit=1000, lease=timedelta(seconds=30)
        )
        assert not {p.idempotency_key for p in later} & mine

        for event in events:
            await repo.remove(event.idempotency_key)
            assert await repo.get(event.idempotency_key) is None
        await engine.dispose()

    asyncio.run(scenario())


# -- Phase 4: content, API clients, reviews ------------------------------------------


def test_content_is_stored_once_per_revision(
    app_settings: DatabaseSettings,
) -> None:
    from safestream_db.content import ContentRepository

    async def scenario() -> None:
        engine = create_engine(app_settings)
        repo = ContentRepository(engine)
        event = ContentEvent.new_text("hello there", source="api")
        assert await repo.save(event) is True
        assert await repo.save(event) is False
        stored = await repo.get(event.idempotency_key)
        assert stored is not None and stored.text == "hello there"
        image = ContentEvent.new_image("s3://raw-media/x.png", source="api")
        assert await repo.save(image) is True
        assert (await repo.get(image.idempotency_key)).media_ref == (  # type: ignore[union-attr]
            "s3://raw-media/x.png"
        )
        await engine.dispose()

    asyncio.run(scenario())


def test_api_clients_are_unique_and_only_revocable(
    app_settings: DatabaseSettings,
) -> None:
    from safestream_db.clients import ApiClientRepository, ClientExists

    async def scenario() -> None:
        engine = create_engine(app_settings)
        repo = ApiClientRepository(engine)
        name = f"c{uuid.uuid4().hex[:8]}"
        created = await repo.create(
            name=name,
            key_sha256=uuid.uuid4().hex * 2,
            scopes={"read", "audit"},
            role="auditor",
            rate_limit_per_minute=120,
        )
        assert (
            created.scopes == {"audit", "read"} and created.revoked_at is None
        )
        assert (await repo.find_by_hash(created.key_sha256)) == created
        with pytest.raises(ClientExists):
            await repo.create(
                name=name,
                key_sha256=uuid.uuid4().hex * 2,
                scopes={"read"},
                role=None,
                rate_limit_per_minute=1,
            )
        # A service (no role) can never hold the audit scope.
        with pytest.raises(DBAPIError, match="audit_needs_reviewer_role"):
            await repo.create(
                name=f"s{uuid.uuid4().hex[:8]}",
                key_sha256=uuid.uuid4().hex * 2,
                scopes={"audit"},
                role=None,
                rate_limit_per_minute=1,
            )
        assert await repo.revoke(name) is True
        assert await repo.revoke(name) is False
        revoked = await repo.find_by_hash(created.key_sha256)
        assert revoked is not None and revoked.revoked_at is not None
        assert not revoked.active(utcnow())
        await engine.dispose()

    asyncio.run(scenario())


async def _decided(engine: Any, policy: str, **overrides: object) -> Any:
    from safestream_db.content import ContentRepository
    from safestream_db.decisions import DecisionRepository, PolicyRepository

    await PolicyRepository(engine).register(policy, "c" * 64, {"v": policy})
    event = ContentEvent.new_text(f"text {uuid.uuid4()}", source="api")
    await ContentRepository(engine).save(event)
    decision = make_decision(event, policy, **overrides)
    stored, _ = await DecisionRepository(engine).save(decision)
    return event, stored


def review(
    decision: Any, action: str, role: str = "auditor", **extra: Any
) -> Any:
    from safestream_common.schemas import AuditEvent, Reviewer

    return AuditEvent(
        event_id=uuid.uuid4(),
        content_id=decision.content_id,
        decision_event_id=decision.event_id,
        action=action,  # type: ignore[arg-type]
        reviewer=Reviewer(id=str(uuid.uuid4()), role=role),  # type: ignore[arg-type]
        occurred_at=utcnow(),
        **extra,
    )


def test_reviews_form_a_linear_history(app_settings: DatabaseSettings) -> None:
    from safestream_db.audit import (
        ReviewConflict,
        ReviewRepository,
        UnknownDecision,
    )

    async def scenario() -> None:
        engine = create_engine(app_settings)
        repo = ReviewRepository(engine)
        _, decision = await _decided(
            engine, f"p-{uuid.uuid4().hex[:6]}", decision="review_required"
        )
        first = review(decision, "escalate")
        stored, created = await repo.add(first, previous_review_id=None)
        assert created and stored.event == first
        # Retrying the same review is a no-op.
        assert (await repo.add(first, previous_review_id=None))[1] is False

        # Two reviewers acting on the same state: exactly one wins.
        a = review(decision, "confirm", "supervisor")
        b = review(decision, "overturn", "supervisor", final_decision="allow")
        results = await asyncio.gather(
            repo.add(a, previous_review_id=first.event_id),
            repo.add(b, previous_review_id=first.event_id),
            return_exceptions=True,
        )
        assert sum(isinstance(r, ReviewConflict) for r in results) == 1
        # Acting on a stale state (as if nobody had escalated) also conflicts.
        with pytest.raises(ReviewConflict):
            await repo.add(review(decision, "confirm"), previous_review_id=None)
        with pytest.raises(UnknownDecision):
            await repo.add(
                review(
                    make_decision(
                        ContentEvent.new_text("x", source="api"), "p"
                    ),
                    "confirm",
                ),
                previous_review_id=None,
            )
        history = await repo.history(decision.event_id)
        assert [r.event.action for r in history][0] == "escalate"
        assert len(history) == 2
        await engine.dispose()

    asyncio.run(scenario())


def test_a_failed_publish_stores_no_review(
    app_settings: DatabaseSettings,
) -> None:
    from safestream_db.audit import ReviewRepository

    async def scenario() -> None:
        engine = create_engine(app_settings)
        repo = ReviewRepository(engine)
        _, decision = await _decided(engine, f"p-{uuid.uuid4().hex[:6]}")

        async def broker_down() -> None:
            raise ConnectionError("kafka unavailable")

        attempt = review(decision, "confirm")
        with pytest.raises(ConnectionError):
            await repo.add(
                attempt, previous_review_id=None, before_commit=broker_down
            )
        assert await repo.get(attempt.event_id) is None
        assert (await repo.add(attempt, previous_review_id=None))[1] is True
        await engine.dispose()

    asyncio.run(scenario())


def test_decision_views_join_content_reviews_and_paginate(
    app_settings: DatabaseSettings,
) -> None:
    from safestream_db.audit import DecisionViews, QueueFilter, ReviewRepository

    async def scenario() -> None:
        engine = create_engine(app_settings)
        policy = f"p-{uuid.uuid4().hex[:6]}"
        views = DecisionViews(engine)
        reviews = ReviewRepository(engine)
        made = [
            await _decided(engine, policy, decision="review_required")
            for _ in range(5)
        ]
        _, blocked = await _decided(engine, policy, decision="block")
        # An image decision whose content event never arrived.
        orphan = make_decision(
            ContentEvent.new_image("s3://raw-media/o.png", source="api"),
            policy,
            decision="review_required",
            model_versions=[{"worker": "cv", "name": "m", "version": "1"}],
        )
        from safestream_db.decisions import DecisionRepository

        await DecisionRepository(engine).save(orphan)

        overturned = made[0][1]
        r = review(overturned, "overturn", final_decision="block")
        await reviews.add(r, previous_review_id=None)
        await reviews.add(
            review(made[1][1], "escalate"), previous_review_id=None
        )

        view = await views.latest_for_content(overturned.content_id)
        assert view is not None
        assert view.review_state == "overturned"
        assert view.effective_decision == "block"
        assert view.decision.decision == "review_required"
        assert view.text == made[0][0].payload.text
        assert view.content_type == "text" and view.source == "api"
        # Confirming an overturn keeps the overturned verdict in force.
        await reviews.add(
            review(overturned, "confirm", "supervisor"),
            previous_review_id=r.event_id,
        )
        again = await views.by_event_id(overturned.event_id)
        assert again is not None and again.review_state == "confirmed"
        assert again.effective_decision == "block"

        orphan_view = await views.by_event_id(orphan.event_id)
        assert orphan_view is not None
        assert orphan_view.content_type == "image" and orphan_view.text is None

        mine = {d.event_id for _, d in made} | {
            orphan.event_id,
            blocked.event_id,
        }
        pending: list[Any] = []
        cursor = None
        while True:
            page = await views.queue(
                QueueFilter(
                    decisions=["review_required"],
                    states=["unreviewed", "escalated"],
                    limit=2,
                    after=cursor,
                )
            )
            pending += [v for v in page.items if v.decision.event_id in mine]
            if page.next_cursor is None:
                break
            cursor = page.next_cursor
        ids = [v.decision.event_id for v in pending]
        assert len(ids) == len(set(ids))
        assert set(ids) == {d.event_id for _, d in made[1:]} | {orphan.event_id}
        times = [v.decision.decided_at for v in pending]
        assert times == sorted(times)

        images = await views.queue(QueueFilter(content_type="image", limit=500))
        assert orphan.event_id in {v.decision.event_id for v in images.items}
        newest = await views.queue(QueueFilter(oldest_first=False, limit=1))
        assert newest.items and newest.next_cursor is not None
        await engine.dispose()

    asyncio.run(scenario())


# -- Phase 5: lineage, monitoring, retention -----------------------------------------


def test_a_model_version_means_one_specification(
    app_settings: DatabaseSettings,
) -> None:
    from safestream_db.mlops import ModelConflict, register_model

    async def scenario() -> None:
        engine = create_engine(app_settings)
        spec = {"uri": "file:///m", "task": "multi_label"}

        async def register(sha256: str) -> bool:
            return await register_model(
                engine,
                worker="nlp",
                name="lineage",
                version="1",
                spec_sha256=sha256,
                spec=spec,
            )

        assert await register("a" * 64)
        assert not await register("a" * 64)  # a restart
        with pytest.raises(ModelConflict, match="new `version`"):
            await register("b" * 64)
        await engine.dispose()

    asyncio.run(scenario())


def test_monitor_reads_samples_labels_and_keeps_the_first_baseline(
    owner: DatabaseSettings,
    roles: RoleSettings,
    app_settings: DatabaseSettings,
) -> None:
    from safestream_common.schemas import GroundTruth
    from safestream_db.content import ContentRepository
    from safestream_db.mlops import (
        GroundTruthRepository,
        MonitorRepository,
        ServedModel,
    )

    async def scenario() -> None:
        write = create_engine(app_settings)
        # Everything the monitor does, it does with its own role.
        engine = create_engine(as_service(owner, roles, "mlops_worker"))
        monitor = MonitorRepository(engine)
        truth = GroundTruthRepository(engine)
        model = ServedModel("nlp", "toxic-bert", "monitored")
        start = utcnow()
        for i in range(5):
            event = ContentEvent.new_text("x" * (i + 1), source="jigsaw")
            await ContentRepository(write).save(event)
            await PostgresResultRepository(write).save(
                result_for(
                    event,
                    model=ModelRef(name=model.name, version=model.version),
                    scores={"toxic": i / 10},
                    produced_at=start + timedelta(seconds=i),
                ),
                source_occurred_at=event.occurred_at,
            )
            label = GroundTruth(
                event_id=uuid.uuid4(),
                content_id=event.content_id,
                source="jigsaw",
                taxonomy="jigsaw",
                labels={"toxic": 1 if i > 2 else 0},
                occurred_at=utcnow(),
            )
            assert await truth.save(label)
            assert not await truth.save(label)  # redelivered

        long_ago = start - timedelta(days=1)
        assert model in await monitor.served_since(long_ago)
        first = await monitor.samples(
            model, after=long_ago, limit=3, newest=False
        )
        assert first.features["score:toxic"] == [0.0, 0.1, 0.2]
        assert first.features["text_length"] == [1, 2, 3]
        assert first.last_at == start + timedelta(seconds=2)
        await monitor.save_baselines(model, first)

        assert first.last_at is not None
        rest = await monitor.samples(
            model, after=first.last_at, limit=10, newest=True
        )
        assert sorted(rest.features["score:toxic"]) == [0.3, 0.4]
        await monitor.save_baselines(model, rest)  # too late: frozen
        kept = await monitor.baselines(model)
        assert kept["score:toxic"].samples == [0.0, 0.1, 0.2]

        labelled = await monitor.labelled_scores(
            model, since=long_ago, limit=10
        )
        assert sum(labels["toxic"] for _, labels in labelled) == 2
        assert len(labelled) == 5
        await engine.dispose()
        await write.dispose()

    asyncio.run(scenario())


def test_retention_deletes_content_and_forgets_reviewers(
    owner: DatabaseSettings,
    roles: RoleSettings,
    app_settings: DatabaseSettings,
) -> None:
    from safestream_common.schemas import AuditEvent, Reviewer
    from safestream_db.audit import DecisionViews, QueueFilter, ReviewRepository
    from safestream_db.content import ContentRepository
    from safestream_db.decisions import DecisionRepository, PolicyRepository
    from safestream_db.mlops import MonitorRepository

    async def scenario() -> None:
        engine = create_engine(app_settings)
        await PolicyRepository(engine).register("retention", "c" * 64, {})
        decisions = DecisionRepository(engine)
        content = ContentRepository(engine)
        reviews = ReviewRepository(engine)

        async def item(age_days: int) -> tuple[ContentEvent, Any]:
            event = ContentEvent.new_text(f"{age_days} days", source="api")
            await content.save(event)
            decision = make_decision(
                event, "retention", decision="review_required"
            )
            await decisions.save(decision)
            await reviews.add(
                AuditEvent(
                    event_id=uuid.uuid4(),
                    content_id=event.content_id,
                    decision_event_id=decision.event_id,
                    action="overturn",
                    final_decision="block",
                    reviewer=Reviewer(id="fran", role="supervisor"),
                    note="names a person",
                    occurred_at=utcnow(),
                ),
                previous_review_id=None,
            )
            async with engine.begin() as conn:
                await conn.execute(
                    text(
                        "UPDATE content_events SET stored_at = now()"
                        " - make_interval(days => :d) WHERE event_id = :id"
                    ),
                    {"d": age_days, "id": event.event_id},
                )
                await conn.execute(
                    text(
                        "UPDATE decisions SET created_at = now()"
                        " - make_interval(days => :d) WHERE event_id = :id"
                    ),
                    {"d": age_days, "id": decision.event_id},
                )
                await conn.execute(
                    text(
                        "UPDATE audit_reviews SET created_at = now()"
                        " - make_interval(days => :d)"
                        " WHERE decision_event_id = :id"
                    ),
                    {"d": age_days, "id": decision.event_id},
                )
            return event, decision

        fresh, fresh_decision = await item(29)
        old, old_decision = await item(31)
        _, ancient_decision = await item(185)

        monitor = create_engine(as_service(owner, roles, "mlops_worker"))
        purge = MonitorRepository(monitor).purge_expired
        assert await purge() == (2, 1)
        assert await purge() == (0, 0)  # nothing left to do
        await monitor.dispose()

        assert await content.get(fresh.idempotency_key) is not None
        assert await content.get(old.idempotency_key) is None

        [kept] = await reviews.history(old_decision.event_id)
        assert kept.event.reviewer.id == "fran"
        assert kept.event.note == "names a person"
        [anonymous] = await reviews.history(ancient_decision.event_id)
        assert anonymous.event.reviewer.id == "anonymised"
        assert anonymous.event.note is None
        assert anonymous.event.action == "overturn"

        views = DecisionViews(engine)
        view = await views.by_event_id(ancient_decision.event_id)
        assert view is not None  # the outcome outlives the reviewer's name
        assert view.effective_decision == "block" and view.text is None
        queue = await views.queue(
            QueueFilter(states=("overturned",), limit=100)
        )
        listed = {v.decision.event_id for v in queue.items}
        assert fresh_decision.event_id in listed
        assert old_decision.event_id not in listed

        async with engine.connect() as conn:
            runs = (
                await conn.execute(
                    text(
                        "SELECT content_days, review_days, content_deleted"
                        " FROM retention_runs ORDER BY id"
                    )
                )
            ).all()
        assert [tuple(r) for r in runs] == [(30, 184, 2), (30, 184, 0)]
        await engine.dispose()

    asyncio.run(scenario())


def test_overturn_rate_ignores_items_the_machine_left_open(
    app_settings: DatabaseSettings,
) -> None:
    from safestream_common.schemas import AuditEvent, Reviewer
    from safestream_db.audit import ReviewRepository
    from safestream_db.decisions import DecisionRepository, PolicyRepository
    from safestream_db.metrics import summary

    async def scenario() -> None:
        engine = create_engine(app_settings)
        async with engine.begin() as conn:
            await conn.execute(text("TRUNCATE audit_reviews"))
        await PolicyRepository(engine).register("overturns", "d" * 64, {})
        # machine verdict -> what the reviewer did
        for machine, action, final in (
            ("block", "confirm", None),
            ("allow", "confirm", None),
            ("block", "confirm", None),
            ("block", "overturn", "allow"),
            ("review_required", "overturn", "block"),
            ("review_required", "overturn", "allow"),
        ):
            event = ContentEvent.new_text("x", source="api")
            decision = make_decision(event, "overturns", decision=machine)
            await DecisionRepository(engine).save(decision)
            await ReviewRepository(engine).add(
                AuditEvent(
                    event_id=uuid.uuid4(),
                    content_id=event.content_id,
                    decision_event_id=decision.event_id,
                    action=action,  # type: ignore[arg-type]
                    final_decision=final,  # type: ignore[arg-type]
                    reviewer=Reviewer(id="r", role="supervisor"),
                    occurred_at=utcnow(),
                ),
                previous_review_id=None,
            )
        reviews = (await summary(engine, window_minutes=5))["reviews"]
        assert reviews["by_action"] == {"confirm": 3, "overturn": 3}
        assert reviews["overturn_rate"] == 0.25
        await engine.dispose()

    asyncio.run(scenario())
