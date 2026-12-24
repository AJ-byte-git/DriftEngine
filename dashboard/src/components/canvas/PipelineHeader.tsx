import type { JSX } from 'react'
import type { Scenario } from '../../types'

interface PipelineHeaderProps {
  scenario: Scenario
  onScenarioChange: (scenario: Scenario) => void
}

const SCENARIO_LABELS: Readonly<Record<Scenario, string>> = {
  flat_json: 'Flat JSON',
  nested_json: 'Nested JSON',
  type_conflict: 'Type Conflict',
}

function isScenario(value: string): value is Scenario {
  return value in SCENARIO_LABELS
}

const FIELD =
  'h-8 rounded-md border border-[var(--c-border)] bg-[var(--c-bg-elevated)] px-2 text-sm text-[var(--c-text-primary)]'

/** Bar above the canvas. Job tracking is wired in Phase 5. */
export default function PipelineHeader({ scenario, onScenarioChange }: PipelineHeaderProps): JSX.Element {
  return (
    <header className="grid h-12 shrink-0 grid-cols-[1fr_auto_1fr] items-center gap-4 border-b border-[var(--c-border)] bg-[var(--c-bg-surface)] px-4">
      <h1 className="font-semibold text-white">Pipeline</h1>

      <select
        aria-label="Scenario"
        className={FIELD}
        value={scenario}
        onChange={(event) => {
          if (isScenario(event.target.value)) onScenarioChange(event.target.value)
        }}
      >
        {Object.entries(SCENARIO_LABELS).map(([value, label]) => (
          <option key={value} value={value}>
            {label}
          </option>
        ))}
      </select>

      <div className="flex items-center justify-end gap-2">
        <label htmlFor="track-job" className="whitespace-nowrap text-sm text-[var(--c-text-secondary)]">
          Track Job:
        </label>
        <input id="track-job" type="text" placeholder="job_id…" className={`${FIELD} w-44 min-w-0`} />
        <button
          type="button"
          disabled
          className={`${FIELD} disabled:cursor-not-allowed disabled:opacity-40`}
        >
          Track
        </button>
      </div>
    </header>
  )
}
