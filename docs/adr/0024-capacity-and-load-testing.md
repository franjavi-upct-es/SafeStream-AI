# ADR-0024: Consumers work on several partitions at once; load tests go through the public API

- **Status:** Accepted (2026-12-31)
- **Date:** 2026-12-30
- **Related:** ADR-0013, ADR-0014, ADR-0015; ARCHITECTURE.md §1, §5, §10;
  `safestream_common.consumer`, `tests/load/`, `docs/runbooks/startup.md`

## Context

Phase 6 has to show that the SLOs hold at 5 events/s with real models. The first
measurements on a 2-CPU machine were misleading: with short generated texts the
target passed, and with real comments from the Jigsaw data it failed badly (text
p95 5.8 s against 800 ms, and 41 of 300 verdicts timed out). On one core of that
machine `toxic-bert` needs 200 ms for a typical comment and 600 ms for the
longest twentieth.

Two things limited throughput:

- Every consumer handled one message at a time, whatever the machine. A second
  replica was the only way to use more cores.
- Offsets were committed per batch, so one slow message held up all partitions.

## Decision

**Consumers.** `ContractConsumer` handles up to `KAFKA_CONSUMER_CONCURRENCY`
partitions at the same time.

- Records of one partition are still handled one by one, in order. The key is
  the content id, so everything about an item stays in order within a topic.
- Partitions at work are not polled; the others are, so a slow message delays
  only its own partition.
- Each partition commits its own offset when its records are done.
- On shutdown the message in hand is finished and committed; the rest stays in
  Kafka.
- A message stuck in its handler makes the service unready, even though the loop
  keeps polling.

Each worker's concurrency, torch threads and CPU limit are set in `.env`. Topics
get 6 partitions instead of 3, because concurrency cannot exceed them and more
partitions mean fewer short texts queueing behind a long one.

**Load tests.** `make load-test` submits texts and images to the gateway and
waits for the verdicts on the WebSocket with 20 viewers connected.

- Items are sent when they are due, however busy the system is, and latency
  counts from the due time. A test that waits for the system would hide the
  overload it is looking for.
- An item that is refused, never decided or decided without its model results
  fails the test, whatever the percentiles say.
- Texts come from the Jigsaw data when it is available. A result with generated
  texts does not count as proof.

**Queue queries.** The review queue only looks at verdicts whose content can
still exist, with an index on verdict and time. Verdicts are kept for ever, and
the queue used to walk through all the expired ones first.

## Consequences

- One process uses several cores. Replicas remain possible, but are no longer
  needed for that.
- Two results of one item can be handled at the same moment. The join already
  allowed for this (ADR-0015): one verdict is stored, and it may be published
  twice.
- embedding-worker follows verdicts and reviews one at a time, and re-applies
  the reviews of a verdict when it sees it, because the two topics have no order
  between them.
- Measured on the 2-CPU machine with real comments: 3 events/s pass every SLO
  (text p95 660 ms, image p95 962 ms). At 5 events/s its CPU is full, a backlog
  builds up, and most items time out to `review_required`.
- Measured on the target machine, a laptop with an i9-13900H: 5 events/s pass
  every SLO (text p95 452 ms, image p95 273 ms, live push p95 39 ms) with
  nothing lost. At 10 events/s nlp-worker reached its limit of 2 CPUs, not the
  machine's.
- Existing stacks get the new partitions on the next `make up`. Items already in
  Kafka keep their partition, so for a moment two revisions of one item may be
  handled out of order. Nothing depends on that order.
- Partitions can never be reduced again.
- A load test leaves its items in the database.

## Alternatives considered

- **More replicas of each worker:** works, but every replica loads its own copy
  of the model (450–630 MB of memory each), and Compose publishes one host port
  per service.
- **Batching texts into one model call:** pads short texts to the length of the
  longest and delays them for it, which hurts the p95 the SLO is about.
- **Int8 quantisation or ONNX Runtime:** likely two to three times faster on
  CPU, but it changes the scores, so it needs a new model version, an evaluation
  and new thresholds. Worth it if a target machine fails the test.
- **k6 or Locust:** another tool and language, and neither follows an item from
  HTTP to a verdict on a WebSocket without custom code.
