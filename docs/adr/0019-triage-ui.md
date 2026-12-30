# ADR-0019: Same-origin React UI, keyboard-first triage, occlusion highlighting

- **Status:** Accepted (2026-12-26)
- **Date:** 2026-11-22
- **Related:** ADR-0013, ADR-0017, ADR-0018; ARCHITECTURE.md §4, §8; `ui/`,
  `ml/safestream_ml/inference/nlp_predictor.py` (`explain`),
  `services/nlp-worker` (`POST /v1/explain`)

## Context

Phase 4 asks for a React/Vite/Tailwind triage view with severity colours and NLP
highlighting, a semantic search view, an MLOps view skeleton and keyboard-first
audit actions. The UI holds API keys, shows harmful content to people for hours,
and must not hard-code hosts (rule 1).

## Decision

**Serving.** The UI is a static bundle served by unprivileged nginx (`ui`
service, `core` profile):

- nginx proxies `/v1` and `/ws` to the api-gateway, so the browser talks to one
  origin. There is no CORS, and no host names in the bundle.
- The Vite dev server does the same through `VITE_API_PROXY_TARGET`
  (`make ui-dev`).
- nginx sends a strict CSP (`default-src 'self'`, images from `blob:` only, no
  framing), `nosniff` and `no-referrer`.

**Sign-in.** Each reviewer has a personal API key (`make api-key ... ROLE=`).
The UI keeps it in `sessionStorage`, so it is gone when the tab closes, and
sends it as `X-API-Key`; the WebSocket gets it in its first frame. Images are
fetched with the key and shown from object URLs, so the media URL alone grants
nothing.

**Triage.**

- The queue (left) shows unreviewed and escalated items for one verdict: "Needs
  review" by default, "Blocked" and "Allowed" for spot checks.
- The focused item (right) shows the text or image, every category score against
  its thresholds, the semantic match and missing workers.
- One key per action: `j`/`k` move, `c` confirm, `a`/`b` overturn to
  allow/block, `e` escalate, `n` note, `h` highlighting, `v` reveal image, `r`
  reload, `?` help. A single table drives both the handler and the help overlay.
- Live decisions join the queue; reviews by others take items out of it.
- A 409 replaces the item with the reviewer's decision and says so.

**Moderator wellbeing.** Images are blurred until revealed (`v`). The theme is
dim and low-glare, and the typeface is Atkinson Hyperlegible Next, bundled
rather than loaded from a CDN. The four status colours keep one meaning
everywhere.

**NLP highlighting by occlusion.**

- `TextClassifier.explain` removes each word in turn and re-scores the text; a
  word's weight is the drop in the explained category's probability.
- It is exact for what the model does and works for any classifier, at the cost
  of one forward pass per word. That is why it runs only on demand, for the item
  an auditor opens: capped at 64 words, one explanation at a time per worker,
  and cached in Redis for a day by text, category and model version.
- nlp-worker serves it on the internal `POST /v1/explain` (bearer token, like
  `/v1/embed`); the gateway exposes `GET /v1/explanations/{decision_event_id}`.
- The UI underlines words, with thickness and opacity growing with contribution,
  so the sentence stays readable.

**Tooling.**

- React 19, Vite 8, Tailwind 4 (CSS-first `@theme`, so no `tailwind.config.ts`),
  TypeScript 6 (the newest typescript-eslint supports).
- Vitest with Testing Library and jsdom; eslint with React Hooks rules.
- Versions are pinned exactly in `package.json` and `package-lock.json`.
- `.npmrc` sets `legacy-peer-deps`: npm 10's resolver loops on an optional peer
  of `@testing-library/jest-dom`.

## Consequences

- No extra auth surface: everything the UI does is a gateway call with the
  reviewer's own key, so rate limits and scopes apply.
- Highlighting costs CPU on the nlp-worker (tens of forward passes per opened
  item); the cache and the one-at-a-time limit bound it.
- The MLOps view is a skeleton over `GET /v1/metrics/summary`. Drift, confusion
  matrices and the model registry arrive with Phase 5.

## Alternatives considered

- **Attention weights or integrated gradients:** attention is not attribution;
  integrated gradients needs model-specific code and is slower to get right than
  occlusion for a first version.
- **Highlights computed in the pipeline (`model_result` field):** a schema
  change and a cost on every item for something only reviewed items need.
- **CORS with the UI on its own origin:** more configuration and a wider attack
  surface for the same result.
- **Keys in localStorage:** survive the session and every XSS bug.
