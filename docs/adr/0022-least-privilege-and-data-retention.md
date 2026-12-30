# ADR-0022: One identity per service, data retention and PII redaction

- **Status:** Proposed
- **Date:** 2026-12-26
- **Related:** ADR-0004, ADR-0009, ADR-0014, ADR-0016, ADR-0018; ARCHITECTURE.md
  §5, §7, §8; `docs/security-checklist.md`; `safestream_db.roles`,
  `infra/scripts/init-acls.sh`, `safestream_common.redaction`

## Context

Until Phase 4 every service shared one PostgreSQL role, and Kafka accepted
anybody. "Only decision-engine writes verdicts" (rule 4) was a convention. The
stack also kept content and reviewer notes for ever, although they hold personal
data.

## Decision

### One identity per service

- **PostgreSQL:** six roles, `safestream_<service>`, each with the tables it
  needs. Two are narrower than a table: mlops-worker can read the length of a
  text but not the text, and embedding-worker sees review outcomes but not
  reviewers or notes. `safestream-db migrate` makes the grants exactly match
  `roles.py` on every run and locks the old shared role.
- **Kafka:** SASL/SCRAM on every listener and one user per service, limited to
  its own topics and consumer groups. The Admin API needs a login too, because
  it can create users.
- Rules 4 and ADR-0009 are now enforced by the broker and the database: a worker
  that tries to publish a verdict, or to read ground truth, is refused.

### Retention

| Data                                   | Kept for                      | Then                              |
| -------------------------------------- | ----------------------------- | --------------------------------- |
| Text (`content_events`)                | `RETENTION_CONTENT_DAYS` = 30 | deleted                           |
| Images (`raw-media`, `quarantine`)     | the same                      | expired by the bucket's lifecycle |
| Reviewer id and note (`audit_reviews`) | `RETENTION_REVIEW_DAYS` = 184 | erased; the outcome stays         |

- 184 days is the longest six calendar months can be. Users can appeal a
  moderation decision for at least six months under the DSA (Article 20), so the
  database refuses a shorter period.
- Old reviews are anonymised instead of deleted. The verdict in force is derived
  from them, so deleting one would silently bring back the machine's verdict and
  put the item back in the queue.
- The rows are purged by one SQL function, `purge_expired()`, which runs with
  its owner's rights and takes no arguments. mlops-worker may call it and still
  holds no right to delete or update anything. Each run is logged in
  `retention_runs`.
- Items whose content is gone leave the review queue: nobody can judge what they
  cannot see.

### PII redaction

decision-engine passes text through a `Redactor` before storing it. The default
masks e-mail addresses, phone numbers, payment cards, IBANs and IP addresses,
and leaves the kind visible (`[phone]`), so a reviewer can still recognise
doxxing. The models always score the original text. `ENGINE_REDACT_PII=false`
turns it off, and another implementation can be plugged in.

### Reviewer login

Reviewers keep personal API keys. Single sign-on moves to the backlog: this is a
personal project with one reviewer.

## Consequences

- Upgrading needs `make clean` once: Redpanda reads its security settings only
  when it starts on an empty volume.
- **An appeal after 30 days finds the verdict, scores and review, but not the
  content.** A deployment that handles appeals should raise
  `RETENTION_CONTENT_DAYS`.
- An item nobody reviews within 30 days drops out of the queue undecided.
- Embeddings stay in Qdrant without an expiry, because the semantic override
  compares new items with them. They hold no text, but a vector says something
  about the text it came from.
- `content.raw` keeps the original text, unmasked, for 7 days and `content.dlq`
  for 30.
- The redactor finds shapes, not meaning: names and postal addresses pass
  through.
- Removing a Kafka grant from the script does not revoke it from a running
  cluster.

## Alternatives considered

- **Row-level security on one shared role:** harder to read and to test than a
  table of grants.
- **A `DELETE` grant for the retention job:** a bug in it could erase anything.
- **mTLS for Kafka clients:** needs a certificate authority locally. The
  settings already accept `SASL_SSL` for production.
- **Redacting before scoring:** changes what the models see, and with it the
  verdict.
