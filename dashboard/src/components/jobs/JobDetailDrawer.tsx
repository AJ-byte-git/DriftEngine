import { Workflow, X } from 'lucide-react'
import { useCallback, useEffect, useRef, useState } from 'react'
import type { JSX, ReactNode } from 'react'
import { useNavigate } from 'react-router-dom'
import { useDialogFocus } from '../../hooks/useDialogFocus'
import { useJobPolling } from '../../hooks/useJobPolling'
import type { JobPollError } from '../../hooks/useJobPolling'
import type { JobRecord } from '../../types'
import { duration, localTime } from './format'
import StatusBadge from './StatusBadge'

interface JobDetailDrawerProps {
  /** The job's row in the list, or null to close. */
  job: JobRecord | null
  /** Changes each time a row is opened: the drawer then takes the focus. */
  focusRequest: number
  onClose: () => void
  /** Where the focus returns if the row that opened the drawer has left the list. */
  returnFocus: (jobId: string | undefined) => HTMLElement | null
}

interface DrawerView {
  job: JobRecord
  /** False while `job` is still the list row, which has no attempt or nodes. */
  live: boolean
  error: JobPollError | null
}

const HEADING = 'text-xs font-semibold uppercase tracking-wider text-[var(--c-text-secondary)]'

function Field({ label, children }: { label: string; children: ReactNode }): JSX.Element {
  return (
    <div className="grid grid-cols-[7.5rem_1fr] gap-2">
      <dt className="text-[var(--c-text-secondary)]">{label}</dt>
      <dd className="min-w-0 break-words text-[var(--c-text-primary)]">{children}</dd>
    </div>
  )
}

/**
 * One job, sliding in over the right edge of the page. It starts from the list row
 * and follows GET /jobs/{id} while open. Closes with × or Escape. A non-modal dialog:
 * the list stays usable beside it.
 */
export default function JobDetailDrawer({
  job,
  focusRequest,
  onClose,
  returnFocus,
}: JobDetailDrawerProps): JSX.Element {
  const navigate = useNavigate()
  const polled = useJobPolling(job?.id ?? null)
  const open = job !== null

  // Keep showing the last job while the drawer slides out.
  const [shown, setShown] = useState<DrawerView | null>(null)
  if (job !== null) {
    const next = polled.job ?? job
    const live = polled.job !== null
    if (shown?.job !== next || shown.live !== live || shown.error !== polled.error) {
      setShown({ job: next, live, error: polled.error })
    }
  }

  useEffect(() => {
    if (!open) return
    const onKeyDown = (event: KeyboardEvent): void => {
      if (event.key === 'Escape') onClose()
    }
    window.addEventListener('keydown', onKeyDown)
    return () => window.removeEventListener('keydown', onKeyDown)
  }, [open, onClose])

  const closeRef = useRef<HTMLButtonElement>(null)
  const shownId = shown?.job.id
  const fallback = useCallback(() => returnFocus(shownId), [returnFocus, shownId])
  const dialog = useDialogFocus({ open, request: focusRequest, initialRef: closeRef, fallback })

  return (
    <div
      {...dialog}
      role="dialog"
      aria-label="Job details"
      // Visibility is only transitioned on the way out, so the focus can move in at once.
      className={`absolute inset-y-0 right-0 z-10 w-[400px] max-w-full overflow-y-auto border-l border-[var(--c-border)] bg-[var(--c-bg-surface)] shadow-2xl duration-200 ease-out motion-reduce:transition-none ${
        open
          ? 'visible translate-x-0 transition-transform'
          : 'invisible translate-x-full transition-[transform,visibility]'
      }`}
    >
      {shown ? (
        <div className="space-y-5 p-5 text-sm">
          <div className="flex items-start justify-between gap-3">
            <div className="min-w-0">
              <h2 className={HEADING}>Job</h2>
              <p className="mt-1 break-all font-mono text-[var(--c-text-primary)]">{shown.job.id}</p>
            </div>
            <button
              ref={closeRef}
              type="button"
              onClick={onClose}
              aria-label="Close job details"
              title="Close (Esc)"
              className="rounded p-1 text-[var(--c-text-secondary)] hover:bg-[var(--c-bg-elevated)] hover:text-white"
            >
              <X size={18} />
            </button>
          </div>

          <button
            type="button"
            onClick={() => navigate(`/pipeline?job=${encodeURIComponent(shown.job.id)}`)}
            className="flex items-center gap-2 rounded-lg bg-[var(--c-accent)] px-4 py-2 font-semibold text-white hover:bg-[var(--c-accent-hover)]"
          >
            <Workflow size={14} />
            View on Pipeline
          </button>

          {shown.error ? (
            <p role="alert" className="rounded-md border border-[var(--c-warning)] px-3 py-2 text-[var(--c-warning)]">
              {shown.error.message}
              {shown.error.kind === 'unavailable' ? ' Retrying…' : ''}
            </p>
          ) : null}

          <dl className="space-y-2">
            <Field label="Status">
              <StatusBadge status={shown.job.status} />
            </Field>
            <Field label="Outcome">
              {shown.job.terminal_status ? <StatusBadge status={shown.job.terminal_status} /> : '—'}
            </Field>
            <Field label="Reason">{shown.job.terminal_reason ?? '—'}</Field>
            <Field label="Source">{shown.job.source_id}</Field>
            <Field label="Table">
              <span className="font-mono">{shown.job.target_table}</span>
            </Field>
            <Field label="Enqueued">{localTime(shown.job.enqueued_at)}</Field>
            <Field label="Started">{localTime(shown.job.started_at)}</Field>
            <Field label="Completed">{localTime(shown.job.completed_at)}</Field>
            <Field label="Worker">{shown.job.worker_id ?? '—'}</Field>
            {shown.live ? (
              <>
                <Field label="Attempt">
                  {shown.job.attempt === null ? '—' : `${shown.job.attempt} of ${shown.job.max_attempts}`}
                </Field>
                <Field label="Current node">{shown.job.current_node ?? '—'}</Field>
              </>
            ) : null}
          </dl>

          <section>
            <h3 className={HEADING}>Nodes</h3>
            {!shown.live ? (
              <p className="mt-2 text-[var(--c-text-secondary)]">
                {shown.error ? 'Not loaded.' : 'Loading…'}
              </p>
            ) : shown.job.nodes.length === 0 ? (
              <p className="mt-2 text-[var(--c-text-secondary)]">No node history.</p>
            ) : (
              <ol className="mt-2 space-y-1">
                {shown.job.nodes.map((run, index) => (
                  // A node runs once per healing attempt, so its name is not a key.
                  <li key={index} className="flex justify-between gap-3 font-mono text-xs">
                    <span className="min-w-0 break-all text-[var(--c-text-primary)]">{run.node}</span>
                    <span
                      className={`whitespace-nowrap ${
                        run.status === 'error'
                          ? 'text-[var(--c-error)]'
                          : 'text-[var(--c-text-secondary)]'
                      }`}
                    >
                      {run.status}
                      {run.completed_at ? ` · ${duration(run.started_at, run.completed_at)}` : ''}
                    </span>
                  </li>
                ))}
              </ol>
            )}
          </section>

          {shown.job.result ? (
            // Keyed, so opening another job starts with the block closed.
            <details key={shown.job.id}>
              <summary className={`${HEADING} cursor-pointer`}>Result</summary>
              <pre className="mt-2 max-h-96 overflow-auto whitespace-pre-wrap break-words rounded-md border border-[var(--c-border)] bg-[var(--c-bg-base)] p-3 font-mono text-xs text-[var(--c-text-primary)]">
                {JSON.stringify(shown.job.result, null, 2)}
              </pre>
            </details>
          ) : (
            // The list row has no result, whatever the job's status.
            <p className="text-[var(--c-text-secondary)]">
              {shown.live || shown.error ? 'No result yet.' : 'Loading the result…'}
            </p>
          )}
        </div>
      ) : null}
    </div>
  )
}
