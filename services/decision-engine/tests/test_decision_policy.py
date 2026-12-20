# services/decision-engine/tests/test_decision_policy.py
"""Policy validation and the pure decision function."""

from pathlib import Path
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError

from decision_engine.policy import (
    Bands,
    Policy,
    content_type_of,
    decide,
    load_policy,
    merge_scores,
)
from safestream_common.schemas import (
    ContentEvent,
    DecisionValue,
    ModelRef,
    ModelResult,
    Neighbour,
    Worker,
    utcnow,
)

REPO_POLICY = (
    Path(__file__).resolve().parents[3] / "shared" / "config" / "policies.yaml"
)
EVENT = ContentEvent.new_text("x", source="api")


def policy(**overrides: object) -> Policy:
    base: dict[str, object] = {
        "version": "test-1",
        "required_workers": {"text": ["nlp", "embedding"], "image": ["cv"]},
        "result_timeout_ms": 5000,
        "thresholds": {"review": 0.35, "block": 0.75},
        "category_thresholds": {"threat": {"review": 0.25, "block": 0.6}},
        "semantic_override": {
            "enabled": True,
            "min_similarity": 0.92,
            "block_categories": ["threat"],
        },
    }
    return Policy.model_validate({**base, **overrides})


def scored(worker: Worker, scores: dict[str, float]) -> ModelResult:
    return ModelResult(
        event_id=uuid4(),
        content_id=EVENT.content_id,
        source_event_id=EVENT.event_id,
        idempotency_key=EVENT.idempotency_key,
        worker=worker,
        model=ModelRef(name=f"{worker}-model", version="1"),
        produced_at=utcnow(),
        latency_ms=1.0,
        scores=scores,
    )


def embedded(*neighbours: Neighbour) -> ModelResult:
    return ModelResult(
        event_id=uuid4(),
        content_id=EVENT.content_id,
        source_event_id=EVENT.event_id,
        idempotency_key=EVENT.idempotency_key,
        worker="embedding",
        model=ModelRef(name="minilm", version="1"),
        produced_at=utcnow(),
        latency_ms=1.0,
        neighbours=list(neighbours),
    )


def neighbour(
    similarity: float,
    decision: DecisionValue,
    category: str = "insult",
    cid: UUID | None = None,
) -> Neighbour:
    return Neighbour(
        content_id=cid or uuid4(),
        similarity=similarity,
        category=category,
        decision=decision,
    )


# -- policy file ---------------------------------------------------------------------


def test_repository_policy_is_valid() -> None:
    loaded = load_policy(REPO_POLICY)
    assert loaded.required_workers == {
        "text": ["nlp", "embedding"],
        "image": ["cv"],
    }
    assert loaded.bands_for("threat").block < loaded.thresholds.block
    assert len(loaded.content_sha256()) == 64


def test_hash_ignores_formatting_but_not_content(tmp_path: Path) -> None:
    a = tmp_path / "a.yaml"
    a.write_text(REPO_POLICY.read_text())
    b = tmp_path / "b.yaml"
    b.write_text(
        "# a comment\n" + REPO_POLICY.read_text().replace(": ", ":   ")
    )
    assert load_policy(a).content_sha256() == load_policy(b).content_sha256()
    changed = policy(thresholds={"review": 0.36, "block": 0.75})
    assert changed.content_sha256() != policy().content_sha256()


@pytest.mark.parametrize(
    "overrides",
    [
        {"thresholds": {"review": 0.8, "block": 0.5}},
        {"required_workers": {"text": ["nlp"]}},
        {"required_workers": {"text": ["nlp", "nlp"], "image": ["cv"]}},
        {"category_thresholds": {"Threat": {"review": 0.1, "block": 0.2}}},
        {"version": "has spaces"},
        {"result_timeout_ms": 10},
        {"unknown_key": 1},
    ],
)
def test_invalid_policies_are_rejected(overrides: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        policy(**overrides)


@pytest.mark.parametrize(
    ("score", "band"),
    [
        (0.0, "allow"),
        (0.3499, "allow"),
        (0.35, "review_required"),
        (0.7499, "review_required"),
        (0.75, "block"),
        (1.0, "block"),
    ],
)
def test_band_boundaries_are_inclusive_at_the_threshold(
    score: float, band: str
) -> None:
    assert Bands(review=0.35, block=0.75).band(score) == band


def test_content_type_of_each_worker() -> None:
    assert content_type_of("cv") == "image"
    assert content_type_of("nlp") == "text"
    assert content_type_of("embedding") == "text"


# -- thresholds --------------------------------------------------------------------------


def test_highest_severity_category_decides() -> None:
    outcome = decide(
        policy(),
        {
            "nlp": scored("nlp", {"toxic": 0.6, "insult": 0.2}),
            "embedding": embedded(),
        },
        set(),
    )
    assert outcome.decision == "review_required"
    assert outcome.reason == "threshold"
    assert (outcome.category, outcome.score) == ("toxic", 0.6)
    assert outcome.thresholds == Bands(review=0.35, block=0.75)
    assert outcome.scores == {"insult": 0.2, "toxic": 0.6}


def test_category_thresholds_can_outrank_a_higher_raw_score() -> None:
    # threat 0.62 >= its block 0.60 beats toxic 0.70 (only review under defaults).
    outcome = decide(
        policy(),
        {
            "nlp": scored("nlp", {"toxic": 0.7, "threat": 0.62}),
            "embedding": embedded(),
        },
        set(),
    )
    assert outcome.decision == "block"
    assert outcome.category == "threat"
    assert outcome.thresholds == Bands(review=0.25, block=0.6)


def test_ties_are_broken_by_score_then_name() -> None:
    outcome = decide(
        policy(),
        {
            "nlp": scored("nlp", {"toxic": 0.5, "insult": 0.5}),
            "embedding": embedded(),
        },
        set(),
    )
    assert outcome.category == "insult"


def test_low_scores_are_allowed() -> None:
    outcome = decide(
        policy(),
        {"nlp": scored("nlp", {"toxic": 0.01}), "embedding": embedded()},
        set(),
    )
    assert outcome.decision == "allow"


def test_scores_from_several_workers_are_merged_by_max() -> None:
    results = {
        "nlp": scored("nlp", {"toxic": 0.2, "nsfw": 0.1}),
        "cv": scored("cv", {"nsfw": 0.9}),
    }
    assert merge_scores(results) == {"nsfw": 0.9, "toxic": 0.2}
    assert decide(policy(), results, set()).category == "nsfw"


def test_no_scores_at_all_is_allow_with_default_thresholds() -> None:
    outcome = decide(policy(), {"embedding": embedded()}, set())
    assert outcome.decision == "allow"
    assert outcome.category is None and outcome.score is None
    assert outcome.thresholds == policy().thresholds


# -- incomplete results ---------------------------------------------------------------------


def test_missing_workers_force_review_but_keep_available_scores() -> None:
    outcome = decide(
        policy(), {"nlp": scored("nlp", {"toxic": 0.99})}, {"embedding"}
    )
    assert outcome.decision == "review_required"
    assert outcome.reason == "incomplete_results"
    assert outcome.missing_workers == ["embedding"]
    assert outcome.category == "toxic" and outcome.score == 0.99
    assert outcome.semantic_match is None


def test_missing_workers_are_sorted() -> None:
    outcome = decide(policy(), {}, {"nlp", "embedding"})
    assert outcome.missing_workers == ["embedding", "nlp"]
    assert outcome.scores == {}


# -- semantic override -------------------------------------------------------------------------


def test_similar_blocked_threat_escalates_to_block() -> None:
    match = neighbour(0.95, "block", "threat")
    outcome = decide(
        policy(),
        {"nlp": scored("nlp", {"toxic": 0.1}), "embedding": embedded(match)},
        set(),
    )
    assert outcome.decision == "block"
    assert outcome.reason == "semantic_override"
    assert outcome.semantic_match == match
    # The models' own view is still recorded.
    assert (outcome.category, outcome.score) == ("toxic", 0.1)


def test_similar_blocked_item_outside_block_categories_only_escalates_to_review() -> (
    None
):
    outcome = decide(
        policy(),
        {
            "nlp": scored("nlp", {"toxic": 0.1}),
            "embedding": embedded(neighbour(0.99, "block", "insult")),
        },
        set(),
    )
    assert outcome.decision == "review_required"
    assert outcome.reason == "semantic_override"


def test_similar_reviewed_item_escalates_allow_to_review() -> None:
    outcome = decide(
        policy(),
        {
            "nlp": scored("nlp", {"toxic": 0.1}),
            "embedding": embedded(neighbour(0.93, "review_required")),
        },
        set(),
    )
    assert outcome.decision == "review_required"


@pytest.mark.parametrize(
    "match",
    [neighbour(0.91, "block", "threat"), neighbour(0.99, "allow", "threat")],
    ids=["below_similarity", "allowed_neighbour"],
)
def test_weak_or_allowed_neighbours_do_not_escalate(match: Neighbour) -> None:
    outcome = decide(
        policy(),
        {"nlp": scored("nlp", {"toxic": 0.1}), "embedding": embedded(match)},
        set(),
    )
    assert outcome.decision == "allow" and outcome.reason == "threshold"
    assert outcome.semantic_match is None


def test_override_never_lowers_a_decision() -> None:
    outcome = decide(
        policy(),
        {
            "nlp": scored("nlp", {"toxic": 0.9}),
            "embedding": embedded(neighbour(0.99, "review_required")),
        },
        set(),
    )
    assert outcome.decision == "block" and outcome.reason == "threshold"


def test_override_can_be_disabled() -> None:
    disabled = policy(
        semantic_override={"enabled": False, "min_similarity": 0.9}
    )
    outcome = decide(
        disabled,
        {
            "nlp": scored("nlp", {"toxic": 0.1}),
            "embedding": embedded(neighbour(0.99, "block", "threat")),
        },
        set(),
    )
    assert outcome.decision == "allow"


def test_most_severe_then_most_similar_neighbour_is_chosen() -> None:
    review = neighbour(0.999, "review_required", "insult")
    block = neighbour(0.95, "block", "threat")
    closer_block = neighbour(0.97, "block", "threat")
    outcome = decide(
        policy(),
        {
            "nlp": scored("nlp", {"toxic": 0.0}),
            "embedding": embedded(review, block, closer_block),
        },
        set(),
    )
    assert outcome.semantic_match == closer_block


def test_decide_is_deterministic() -> None:
    a, b = uuid4(), uuid4()
    results = {
        "nlp": scored("nlp", {"toxic": 0.4, "insult": 0.4}),
        "embedding": embedded(
            neighbour(0.95, "block", "threat", a),
            neighbour(0.95, "block", "threat", b),
        ),
    }
    outcomes = [decide(policy(), results, set()) for _ in range(20)]
    assert all(o == outcomes[0] for o in outcomes)
    assert outcomes[0].semantic_match is not None
    assert outcomes[0].semantic_match.content_id == min(a, b, key=str)
