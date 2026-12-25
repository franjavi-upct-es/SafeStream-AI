# services/api-gateway/api_gateway/reviews.py
"""Who may review what (ARCHITECTURE.md section 8, ADR-0018).

    state \\ role    viewer   auditor                    supervisor / admin
    unreviewed      -        confirm, overturn,         confirm, overturn
                             escalate
    escalated       -        -                          confirm, overturn
    confirmed       -        -                          confirm, overturn
    overturned      -        -                          confirm, overturn

Auditors make first-line calls and hand doubtful items to a supervisor;
supervisors resolve escalations and may revisit any closed review. An
overturn must change the verdict in force, and `review_required` is not a
final verdict a human can hand down: such an item is resolved by overturning
it to `allow` or `block` (or escalated), never confirmed.
"""

from dataclasses import dataclass
from typing import Literal

Action = Literal["confirm", "overturn", "escalate"]
_SENIOR = {"supervisor", "admin"}


@dataclass(frozen=True, slots=True)
class Refusal:
    status: Literal[403, 409, 422]
    detail: str


def check_review(
    *,
    role: str | None,
    state: str,
    action: Action,
    final_decision: str | None,
    effective_decision: str,
) -> Refusal | None:
    """None when allowed; otherwise why not, with the HTTP status to return."""
    if role is None or role == "viewer":
        return Refusal(
            403, "this API key cannot review (needs a reviewer role)"
        )
    if action == "overturn":
        if final_decision not in ("allow", "block"):
            return Refusal(
                422, "an overturn needs final_decision `allow` or `block`"
            )
        if final_decision == effective_decision:
            return Refusal(
                422, f"the verdict in force is already `{effective_decision}`"
            )
    elif final_decision is not None:
        return Refusal(422, "final_decision is only allowed with `overturn`")
    if action == "confirm" and effective_decision == "review_required":
        return Refusal(
            422,
            "`review_required` is not a final verdict: overturn it to "
            "allow or block",
        )
    if role in _SENIOR:
        if action == "escalate":
            return Refusal(
                422, "supervisors resolve escalations; they do not escalate"
            )
        return None
    # auditor
    if state != "unreviewed":
        return Refusal(
            403, f"a {state} decision can only be reviewed by a supervisor"
        )
    return None
