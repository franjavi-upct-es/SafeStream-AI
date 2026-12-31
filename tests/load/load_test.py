# tests/load/load_test.py
"""Load test of the running stack, through the public API.

    make load-test                                  # the release targets
    make load-test LOAD_ARGS="--rates 5,10,20 --viewers 50"

For each rate it submits texts and images to `POST /v1/ingest[/image]` at a
constant pace, watches the verdicts arrive on `WS /ws/stream` with several
viewers at once, and compares the latencies with the SLOs. One path covers
ingestion, inference, decision and the WebSocket fan-out.

* The pace is open-loop: items are sent when they are due, whether or not the
  system keeps up, and latency counts from the due time.
* Each step starts after the previous one drained.
* Texts come from a Jigsaw CSV when `--texts` names one, else they are
  generated. Images are always generated (ADR-0010).
* API clients are created for the run and revoked at the end.
* The report goes to `data/load/` (gitignored) as Markdown and JSON. It holds
  numbers only, never the texts.

The submitted items stay in the database like any other content, tagged
`metadata.load_test`, and those sent to review show up in the queue. Use a
stack whose data you can throw away.

Exit code: 0 when the target rate passed, 1 when it did not, 2 when the test
could not run.
"""

import argparse
import asyncio
import contextlib
import itertools
import json
import os
import platform
import random
import subprocess
import sys
import time
from collections.abc import AsyncIterator, Iterator
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
from load_report import Item, Step, judge, markdown, sustained_rate
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed

from api_gateway.auth import hash_key, new_key
from ingestion_producer.sources import (
    JigsawCsvSource,
    SyntheticImageSource,
    SyntheticTextSource,
)
from safestream_common.schemas import utcnow
from safestream_db.clients import ApiClientRepository
from safestream_db.results import create_engine
from safestream_db.settings import DatabaseSettings

# GATEWAY_WS_MAX_CONNECTIONS_PER_CLIENT is 5 by default.
VIEWERS_PER_KEY = 5
MAX_RATE_LIMIT = 100_000  # per minute; the most api_clients allows
OUT = Path("data/load")


class CannotRun(Exception):
    """The stack is not up, or not in a state that can be measured."""


def gateway_url() -> str:
    return (
        f"http://{os.environ['HOST_BIND_ADDRESS']}:"
        f"{os.environ['GATEWAY_HTTP_HOST_PORT']}"
    )


# -- the machine ---------------------------------------------------------------


def _run(*command: str) -> str:
    with contextlib.suppress(OSError, subprocess.SubprocessError):
        done = subprocess.run(
            command, capture_output=True, text=True, timeout=20, check=False
        )
        if done.returncode == 0:
            return done.stdout.strip()
    return ""


def describe_machine() -> dict[str, str]:
    cpu, memory = platform.processor() or platform.machine(), "unknown"
    with contextlib.suppress(OSError):
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
        total_kb = int(Path("/proc/meminfo").read_text().split()[1])
        memory = f"{total_kb / 1024**2:.1f} GiB"
    docker = _run("docker", "info", "--format", "{{.NCPU}} {{.MemTotal}}")
    about = {"CPU": f"{cpu}, {os.cpu_count()} threads", "Memory": memory}
    if docker:
        cpus, total = docker.split()
        about["Docker sees"] = f"{cpus} CPUs, {int(total) / 1024**3:.1f} GiB"
    return about


async def sample_cpu(into: dict[str, list[float]]) -> None:
    """Collect `docker stats` until cancelled; without Docker, do nothing."""
    while True:
        out = await asyncio.to_thread(
            _run,
            *("docker", "stats", "--no-stream", "--format"),
            "{{.Name}} {{.CPUPerc}}",
        )
        if not out:
            return
        for line in out.splitlines():
            name, _, percent = line.partition(" ")
            with contextlib.suppress(ValueError):
                into.setdefault(name, []).append(float(percent.rstrip("%")))
        await asyncio.sleep(1)


# -- the content ---------------------------------------------------------------


def endless_texts(path: Path | None, seed: int) -> Iterator[str]:
    rng = random.Random(seed)
    source: Any = (
        JigsawCsvSource(path) if path else SyntheticTextSource(rng, 500)
    )
    for lap in itertools.count():
        for item in source:
            # A repeated text is a near-duplicate, which the semantic override
            # treats differently; the lap number keeps laps distinguishable.
            yield item.text if lap == 0 else f"{item.text} ({lap})"


def endless_images(seed: int) -> Iterator[bytes]:
    source = SyntheticImageSource(random.Random(seed))
    while True:
        for item in source:
            yield item.data


# -- API clients ---------------------------------------------------------------


@contextlib.asynccontextmanager
async def api_clients(
    run_id: str, viewers: int
) -> AsyncIterator[tuple[str, list[str]]]:
    """One ingest key and enough read keys; revoked when the test ends."""
    engine = create_engine(
        DatabaseSettings(
            host=os.environ["HOST_BIND_ADDRESS"],
            port=int(os.environ["POSTGRES_HOST_PORT"]),
            db=os.environ["POSTGRES_DB"],
            user=os.environ["POSTGRES_USER"],
            password=os.environ["POSTGRES_PASSWORD"],  # type: ignore[arg-type]
        )
    )
    repo = ApiClientRepository(engine)
    names: list[str] = []

    async def create(suffix: str, scopes: set[str], role: str | None) -> str:
        key, name = new_key(), f"load-{run_id}-{suffix}"
        await repo.create(
            name=name,
            key_sha256=hash_key(key),
            scopes=scopes,
            role=role,
            rate_limit_per_minute=MAX_RATE_LIMIT,
            # In case the test is killed before it can revoke them.
            expires_at=utcnow() + timedelta(hours=6),
        )
        names.append(name)
        return key

    try:
        ingest = await create("ingest", {"ingest"}, None)
        readers = [
            await create(f"view{n}", {"read"}, "viewer")
            for n in range((viewers + VIEWERS_PER_KEY - 1) // VIEWERS_PER_KEY)
        ]
        yield ingest, readers
    finally:
        for name in names:
            await repo.revoke(name)
        await engine.dispose()


# -- one viewer ----------------------------------------------------------------


class Board:
    """Matches live messages with the submitted items.

    A verdict can arrive before the API's answer to the submission does, so
    messages about unknown ids are kept and matched later.
    """

    def __init__(self) -> None:
        self.items: dict[str, Item] = {}
        self._early: dict[str, list[tuple[float, dict[str, Any]]]] = {}

    def submitted(self, item: Item) -> None:
        assert item.content_id is not None
        self.items[item.content_id] = item
        for at, data in self._early.pop(item.content_id, []):
            self._apply(item, at, data)

    def received(self, at: float, data: dict[str, Any]) -> None:
        item = self.items.get(data["content_id"])
        if item is None:
            self._early.setdefault(data["content_id"], []).append((at, data))
        else:
            self._apply(item, at, data)

    @staticmethod
    def _apply(item: Item, at: float, data: dict[str, Any]) -> None:
        item.pushed_at.append(at)
        item.decided_at = datetime.fromisoformat(data["decided_at"]).timestamp()
        item.decision, item.reason = data["decision"], data["reason"]


async def open_viewer(key: str) -> ClientConnection:
    ws = await connect(
        gateway_url().replace("http://", "ws://", 1) + "/ws/stream",
        open_timeout=15,
    )
    await ws.send(json.dumps({"type": "auth", "api_key": key}))
    hello = json.loads(await asyncio.wait_for(ws.recv(), 15))
    if hello.get("type") != "ready":
        raise CannotRun(f"the live stream answered {hello}")
    return ws


async def watch(ws: ClientConnection, board: Board, lost: list[str]) -> None:
    try:
        async for raw in ws:
            at = time.time()
            message = json.loads(raw)
            if message.get("type") == "decision":
                board.received(at, message["data"])
    except ConnectionClosed as exc:
        lost.append(str(exc))


# -- one step ------------------------------------------------------------------


async def submit(
    http: httpx.AsyncClient,
    item: Item,
    body: str | bytes,
    board: Board,
    run_id: str,
) -> None:
    try:
        if isinstance(body, str):
            answer = await http.post(
                "/v1/ingest",
                json={"text": body, "metadata": {"load_test": run_id}},
            )
        else:
            answer = await http.post(
                "/v1/ingest/image", files={"file": ("load.png", body)}
            )
    except httpx.HTTPError as exc:
        item.error = type(exc).__name__
        return
    if answer.status_code != 202:
        item.error = f"HTTP {answer.status_code}"
        return
    item.accepted_at = time.time()
    item.content_id = answer.json()["content_id"]
    board.submitted(item)


async def run_step(
    http: httpx.AsyncClient,
    board: Board,
    *,
    rate: float,
    duration_s: float,
    image_ratio: float,
    viewers: int,
    drain_timeout_s: float,
    texts: Iterator[str],
    images: Iterator[bytes],
    run_id: str,
) -> Step:
    count = max(round(rate * duration_s), 1)
    # Evenly spread images: item n is one when the running total steps up.
    kinds = [
        int((n + 1) * image_ratio) > int(n * image_ratio) for n in range(count)
    ]
    # Prepared up front, so that drawing images does not disturb the pace.
    bodies: list[str | bytes] = [
        next(images) if is_image else next(texts) for is_image in kinds
    ]
    cpu: dict[str, list[float]] = {}
    sampler = asyncio.create_task(sample_cpu(cpu))
    start = time.time() + 0.5
    items: list[Item] = []
    async with asyncio.TaskGroup() as group:
        for n, body in enumerate(bodies):
            due = start + n / rate
            await asyncio.sleep(max(due - time.time(), 0))
            item = Item("image" if kinds[n] else "text", due_at=due)
            items.append(item)
            group.create_task(submit(http, item, body, board, run_id))
    ended_at = items[-1].due_at
    sampler.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await sampler

    def waiting() -> bool:
        return any(
            i.accepted_at is not None and len(i.pushed_at) < viewers
            for i in items
        )

    give_up = time.time() + drain_timeout_s
    while waiting() and time.time() < give_up:
        await asyncio.sleep(0.1)
    return judge(
        items,
        rate=rate,
        duration_s=duration_s,
        viewers=viewers,
        ended_at=ended_at,
        cpu={
            name.removeprefix("safestream-ai-"): round(sum(v) / len(v), 1)
            for name, v in cpu.items()
        },
    )


# -- the test ------------------------------------------------------------------


async def check_stack(http: httpx.AsyncClient) -> dict[str, str]:
    """Refuse to measure a stack that is still starting."""
    host = os.environ["HOST_BIND_ADDRESS"]
    about: dict[str, str] = {}
    for name, variable in (
        ("api-gateway", "GATEWAY_HTTP_HOST_PORT"),
        ("decision-engine", "DECISION_ENGINE_HTTP_HOST_PORT"),
        ("nlp-worker", "NLP_WORKER_HTTP_HOST_PORT"),
        ("cv-worker", "CV_WORKER_HTTP_HOST_PORT"),
        ("embedding-worker", "EMBEDDING_WORKER_HTTP_HOST_PORT"),
    ):
        base = f"http://{host}:{os.environ[variable]}"
        try:
            ready = await http.get(f"{base}/readyz")
            status = (await http.get(f"{base}/status")).json()
        except httpx.HTTPError as exc:
            raise CannotRun(f"{name} does not answer: {exc!r}") from exc
        if ready.status_code != 200:
            raise CannotRun(f"{name} is not ready: {ready.text}")
        if "model" in status:
            model = status["model"]
            about[name] = f"{model['name']} ({model['version']})"
    return about


async def load_test(args: argparse.Namespace) -> int:
    run_id = datetime.now(UTC).strftime("%Y%m%d-%H%M%S")
    texts = endless_texts(args.texts, args.seed)
    images = endless_images(args.seed)
    steps: list[Step] = []
    async with contextlib.AsyncExitStack() as stack:
        http = await stack.enter_async_context(
            httpx.AsyncClient(
                base_url=gateway_url(),
                timeout=30,
                limits=httpx.Limits(max_connections=200),
            )
        )
        models = await check_stack(http)
        ingest, readers = await stack.enter_async_context(
            api_clients(run_id, args.viewers)
        )
        http.headers["X-API-Key"] = ingest
        board, lost = Board(), list[str]()
        sockets = []
        for n in range(args.viewers):
            ws = await open_viewer(readers[n // VIEWERS_PER_KEY])
            stack.push_async_callback(ws.close)
            sockets.append(asyncio.create_task(watch(ws, board, lost)))

        async def step(rate: float, duration_s: float) -> Step:
            return await run_step(
                http,
                board,
                rate=rate,
                duration_s=duration_s,
                image_ratio=args.image_ratio,
                viewers=args.viewers,
                drain_timeout_s=args.drain_timeout,
                texts=texts,
                images=images,
                run_id=run_id,
            )

        if args.warm_up:
            print(f"warming up for {args.warm_up:g} s", flush=True)
            await step(min(args.rates), args.warm_up)
        for rate in sorted(args.rates):
            print(f"{rate:g} events/s for {args.duration:g} s", flush=True)
            result = await step(rate, args.duration)
            steps.append(result)
            print(
                "  pass"
                if result.passed
                else f"  FAIL: {'; '.join(result.failures)}",
                flush=True,
            )
            if result.decided < result.submitted:
                # What is left would spill into the next step's numbers.
                print("  still busy after the drain time; stopping here")
                break
        for task in sockets:
            task.cancel()
        await asyncio.gather(*sockets, return_exceptions=True)
        if lost:
            print(f"viewers disconnected: {lost}", file=sys.stderr)

    run = {
        "id": run_id,
        "about": {
            **describe_machine(),
            "Image tag": os.environ.get("SAFESTREAM_IMAGE_TAG", "unknown"),
            "Partitions per topic": os.environ.get("TOPIC_PARTITIONS", "?"),
            **models,
            "Texts": args.texts.name if args.texts else "generated",
            "Images": f"{args.image_ratio:.0%} of the items, generated",
            "Live viewers": args.viewers,
            "Step length": f"{args.duration:g} s after a "
            f"{args.warm_up:g} s warm-up",
        },
    }
    args.out.mkdir(parents=True, exist_ok=True)
    report = markdown(run, steps, args.target)
    path = args.out / f"{run_id}.md"
    path.write_text(report, encoding="utf-8")
    path.with_suffix(".json").write_text(
        json.dumps(
            {
                **run,
                "target": args.target,
                "steps": [{**asdict(s), "passed": s.passed} for s in steps],
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    print(f"\n{report}\nSaved to {path}")
    best = sustained_rate(steps)
    return 0 if best is not None and best >= args.target else 1


def _rates(raw: str) -> list[float]:
    rates = [float(r) for r in raw.split(",")]
    if not rates or min(rates) <= 0:
        raise argparse.ArgumentTypeError("rates must be positive")
    return rates


def _ratio(raw: str) -> float:
    ratio = float(raw)
    if not 0 <= ratio <= 1:
        raise argparse.ArgumentTypeError("must be between 0 and 1")
    return ratio


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="load_test")
    parser.add_argument(
        "--rates",
        type=_rates,
        default=[2.0, 5.0, 10.0],
        help="events per second, one step each (default: 2,5,10)",
    )
    parser.add_argument(
        "--target",
        type=float,
        default=5.0,
        help="the rate that must pass (default: 5)",
    )
    parser.add_argument("--duration", type=float, default=120.0)
    parser.add_argument("--warm-up", type=float, default=20.0)
    parser.add_argument("--drain-timeout", type=float, default=60.0)
    parser.add_argument("--image-ratio", type=_ratio, default=0.25)
    parser.add_argument("--viewers", type=int, default=20)
    parser.add_argument("--texts", type=Path, help="a CSV in the Jigsaw format")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--out", type=Path, default=OUT)
    args = parser.parse_args(argv)
    if args.target > max(args.rates):
        parser.error("--target is above every rate in --rates")
    if args.texts and not args.texts.is_file():
        parser.error(f"{args.texts} does not exist")
    try:
        return asyncio.run(load_test(args))
    except (CannotRun, httpx.HTTPError, OSError) as exc:
        print(f"cannot run: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
