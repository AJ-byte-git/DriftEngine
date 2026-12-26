import { useState } from 'react'
import type { JSX } from 'react'
import type { JobRecord, Scenario } from '../../types'
import JobStatusBadge from '../JobStatusBadge'

interface PipelineHeaderProps {
  scenario: Scenario
  onScenarioChange: (scenario: Scenario) => void
  /** The job in the URL, also when it turned out not to exist. */
  jobId: string | null
  tracking: boolean
  finishedJob: JobRecord | null
  onTrack: (jobId: string) => void
  onStopTracking: () => void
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
  'h-8 rounded-md border border-[var(--c-border)] bg-[var(--c-bg-elevated)] px-2 text-sm text-[var(--c-text-primary)] disabled:cursor-not-allowed disabled:opacity-40'
const BUTTON = `${FIELD} enabled:hover:bg-[var(--c-bg-node-active)]`

/** Mounted only while no job is tracked, so it starts from `initialId` each time. */
function TrackForm({
  initialId,
  onTrack,
}: {
  initialId: string
  onTrack: (jobId: string) => void
}): JSX.Element {
  const [draft, setDraft] = useState(initialId)
  const id = draft.trim()

  return (
    <form
      className="flex items-center gap-2"
      onSubmit={(event) => {
        event.preventDefault()
        if (id) onTrack(id)
      }}
    >
      <label htmlFor="track-job" className="whitespace-nowrap text-sm text-[var(--c-text-secondary)]">
        Track Job:
      </label>
      <input
        id="track-job"
        type="text"
        placeholder="job_id…"
        autoComplete="off"
        spellCheck={false}
        className={`${FIELD} w-44 min-w-0`}
        value={draft}
        onChange={(event) => setDraft(event.target.value)}
      />
      <button type="submit" disabled={!id} className={BUTTON}>
        Track
      </button>
    </form>
  )
}

/** Bar above the canvas: the simulation's scenario and live job tracking. */
export default function PipelineHeader({
  scenario,
  onScenarioChange,
  jobId,
  tracking,
  finishedJob,
  onTrack,
  onStopTracking,
}: PipelineHeaderProps): JSX.Element {
  return (
    <header className="grid h-12 shrink-0 grid-cols-[1fr_auto_1fr] items-center gap-4 border-b border-[var(--c-border)] bg-[var(--c-bg-surface)] px-4">
      <h1 className="font-semibold text-white">Pipeline</h1>

      <select
        aria-label="Scenario"
        className={FIELD}
        value={scenario}
        disabled={tracking}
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
        {tracking && jobId !== null ? (
          <>
            {finishedJob ? (
              <JobStatusBadge job={finishedJob} />
            ) : (
              <span
                className="h-2.5 w-2.5 shrink-0 animate-pulse rounded-full bg-[var(--c-warning)] motion-reduce:animate-none"
                aria-hidden="true"
              />
            )}
            <span title={jobId} className="whitespace-nowrap text-sm text-[var(--c-text-secondary)]">
              {finishedJob ? 'Job' : 'Tracking'}{' '}
              <span className="font-mono text-[var(--c-text-primary)]">
                {jobId.length > 8 ? `${jobId.slice(0, 8)}…` : jobId}
              </span>
            </span>
            <button type="button" className={BUTTON} onClick={onStopTracking}>
              {finishedJob ? 'Clear' : 'Stop'}
            </button>
          </>
        ) : (
          <TrackForm initialId={jobId ?? ''} onTrack={onTrack} />
        )}
      </div>
    </header>
  )
}
