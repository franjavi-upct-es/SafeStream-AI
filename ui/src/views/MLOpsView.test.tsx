// ui/src/views/MLOpsView.test.tsx
import { render, screen, within } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import type { Api } from "../api/client";
import type { MetricsSummary, ModelHealth, ModelReport } from "../api/types";
import { MLOpsView } from "./MLOpsView";

const METRICS: MetricsSummary = {
  window_minutes: 60,
  decisions: { total: 3, by_decision: { block: 1, allow: 2 }, by_reason: { threshold: 3 } },
  reviews: { total: 0, by_action: {}, overturn_rate: null },
  queue: { unreviewed: 0, escalated: 0 },
  latency_ms: { text: { count: 3, p50: 100, p95: 900 } },
  models: [],
  policies: [],
};

function report(overrides: Partial<ModelReport> = {}): ModelReport {
  return {
    worker: "nlp",
    model_name: "toxic-bert",
    model_version: "4d6c22e74ba2",
    recommendation: "retrain",
    reasons: ["score:toxic: major drift (PSI 0.41, p 1e-09)"],
    drift: [
      { feature: "text_length", psi: 0.02, ks: 0.05, p_value: 0.5, status: "stable" },
      { feature: "score:toxic", psi: 0.41, ks: 0.3, p_value: 1e-9, status: "major" },
    ],
    evaluation: {
      labelled: 100,
      any: { tp: 8, fp: 5, fn: 2, tn: 85, precision: 0.6154, recall: 0.8, f1: 0.6957 },
    },
    created_at: new Date().toISOString(),
    ...overrides,
  };
}

function show(health: ModelHealth | Error) {
  const api = {
    metrics: vi.fn().mockResolvedValue(METRICS),
    modelHealth: health instanceof Error ? vi.fn().mockRejectedValue(health) : vi.fn().mockResolvedValue(health),
  };
  render(<MLOpsView api={api as unknown as Api} />);
}

const LINEAGE = {
  worker: "nlp",
  name: "toxic-bert",
  version: "4d6c22e74ba2",
  uri: "hf://unitary/toxic-bert",
  revision: "4d6c22e74ba2fdd2",
  first_served_at: new Date().toISOString(),
};

describe("MLOpsView", () => {
  it("shows what to do, why, and the evidence", async () => {
    show({ reports: [report()], models: [LINEAGE] });
    const card = await screen.findByRole("article", { name: /nlp: toxic-bert/ });
    expect(within(card).getByText("Retrain")).toBeInTheDocument();
    expect(within(card).getByText(/major drift/)).toBeInTheDocument();
    const [worst] = within(within(card).getByRole("list", { name: /Drift/ })).getAllByRole("listitem");
    expect(worst).toHaveTextContent("0.41 major");
    const [harmful] = within(card).getAllByRole("row").slice(1);
    expect(harmful).toHaveTextContent("Harmful82");
    expect(screen.getByText("hf://unitary/toxic-bert")).toBeInTheDocument();
  });

  it("says so when quality cannot be measured", async () => {
    show({ reports: [report({ evaluation: { labelled: 0 }, drift: [], reasons: [], recommendation: "none" })], models: [] });
    expect(await screen.findByText("No action needed")).toBeInTheDocument();
    expect(screen.getByText(/No ground truth/)).toBeInTheDocument();
  });

  it("keeps the rest of the view when model reports fail", async () => {
    show(new Error("down"));
    expect(await screen.findByText(/Model reports are unavailable/)).toBeInTheDocument();
    expect(screen.getByText("900 ms")).toBeInTheDocument();
  });
});
