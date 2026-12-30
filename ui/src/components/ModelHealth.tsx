// ui/src/components/ModelHealth.tsx
// What mlops-worker found at its last check: per model, what to do and why,
// how far its scores moved, and how it does against ground truth.

import type {
  FeatureDrift,
  ModelHealth as Health,
  ModelReport,
} from '../api/types';
import { age, percent } from '../lib/format';
import { categoryLabel } from '../lib/severity';

const ADVICE: Record<
  ModelReport['recommendation'],
  { label: string; tone: string }
> = {
  none: { label: 'No action needed', tone: 'text-allow' },
  investigate: { label: 'Investigate', tone: 'text-review' },
  retrain: { label: 'Retrain', tone: 'text-block' },
};
const DRIFT_TONE: Record<FeatureDrift['status'], string> = {
  stable: 'bg-allow',
  moderate: 'bg-review',
  major: 'bg-block',
};
// PSI has no upper bound; past twice the "major" limit the bar is just full.
const PSI_FULL = 0.5;

function title(report: ModelReport): string {
  return report.worker === 'pipeline'
    ? `Final verdicts, policy ${report.model_version}`
    : `${report.worker}: ${report.model_name} ${report.model_version.slice(0, 12)}`;
}

function featureLabel(feature: string): string {
  return feature.startsWith('score:')
    ? categoryLabel(feature.slice('score:'.length))
    : categoryLabel(feature);
}

export function ModelHealth({ health }: { health: Health }) {
  if (health.reports.length === 0) {
    return (
      <p className="text-muted">
        No model has been checked yet. The first report appears after
        mlops-worker runs.
      </p>
    );
  }
  return (
    <div className="space-y-8">
      {health.reports.map((report) => (
        <article
          key={`${report.worker}-${report.model_name}-${report.model_version}`}
          aria-label={title(report)}
        >
          <h4 className="font-bold">{title(report)}</h4>
          <p>
            <span className={`font-bold ${ADVICE[report.recommendation].tone}`}>
              {ADVICE[report.recommendation].label}
            </span>
            <span className="text-muted">
              , checked {age(report.created_at)}
            </span>
          </p>
          {report.reasons.length > 0 && (
            <ul className="mt-1 text-sm text-muted">
              {report.reasons.map((reason) => (
                <li key={reason}>{reason}</li>
              ))}
            </ul>
          )}
          <div className="mt-3 grid gap-8 lg:grid-cols-2">
            {report.drift.length > 0 && <Drift rows={report.drift} />}
            <Confusion report={report} />
          </div>
        </article>
      ))}
    </div>
  );
}

function Drift({ rows }: { rows: FeatureDrift[] }) {
  return (
    <ul className="space-y-1.5 text-sm" aria-label="Drift against the baseline">
      {[...rows]
        .sort((a, b) => b.psi - a.psi)
        .map((d) => (
          <li
            key={d.feature}
            className="grid grid-cols-[9rem_1fr_7rem] items-center gap-3"
          >
            <span className="text-muted">{featureLabel(d.feature)}</span>
            <span className="h-2 rounded-sm bg-raised">
              <span
                className={`block h-2 rounded-sm ${DRIFT_TONE[d.status]}`}
                style={{ width: `${Math.min(d.psi / PSI_FULL, 1) * 100}%` }}
              />
            </span>
            <span className="text-right">
              {d.psi.toFixed(2)} <span className="text-muted">{d.status}</span>
            </span>
          </li>
        ))}
    </ul>
  );
}

function Confusion({ report }: { report: ModelReport }) {
  const overall = report.evaluation.any;
  if (!overall) {
    return (
      <p className="text-sm text-muted">
        No ground truth for these items, so quality is not measured.
      </p>
    );
  }
  return (
    <div className="text-sm">
      <table className="text-left">
        <caption className="pb-1 text-left text-muted">
          {report.evaluation.labelled} labelled items. Precision{' '}
          {percent(overall.precision)}, recall {percent(overall.recall)}, F1{' '}
          {percent(overall.f1)}
        </caption>
        <thead className="text-muted">
          <tr>
            <td />
            <th scope="col" className="pr-6 font-normal">
              Flagged
            </th>
            <th scope="col" className="font-normal">
              Allowed
            </th>
          </tr>
        </thead>
        <tbody>
          <tr className="border-t border-line">
            <th scope="row" className="py-1 pr-6 font-normal text-muted">
              Harmful
            </th>
            <td>{overall.tp}</td>
            <td className={overall.fn > 0 ? 'font-bold text-block' : ''}>
              {overall.fn}
            </td>
          </tr>
          <tr className="border-t border-line">
            <th scope="row" className="py-1 pr-6 font-normal text-muted">
              Harmless
            </th>
            <td className={overall.fp > 0 ? 'font-bold text-review' : ''}>
              {overall.fp}
            </td>
            <td>{overall.tn}</td>
          </tr>
        </tbody>
      </table>
    </div>
  );
}
