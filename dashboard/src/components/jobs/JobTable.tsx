import { useEffect, useState } from 'react'
import type { JSX } from 'react'
import type { JobRecord } from '../../types'
import { Skeleton } from '../Skeleton'
import { duration, localTime, shortId, timeAgo } from './format'
import StatusBadge from './StatusBadge'

interface JobTableProps {
  /** Undefined while the first response is on its way. */
  jobs: JobRecord[] | undefined
  selectedId: string | null
  onSelect: (job: JobRecord) => void
}

const COLUMNS = ['Job ID', 'Source', 'Table', 'Status', 'Outcome', 'Duration', 'Time ago']
const CELL = 'px-4 py-2.5'
// Names run to 64 characters: cut them off rather than squeeze the other columns.
const NAME = 'max-w-[14rem] truncate'
const CLOCK_MS = 5000

export default function JobTable({ jobs, selectedId, onSelect }: JobTableProps): JSX.Element {
  // "Time ago" moves on even when the list is not being refetched.
  const [, setTick] = useState(0)
  useEffect(() => {
    const id = setInterval(() => setTick((tick) => tick + 1), CLOCK_MS)
    return () => clearInterval(id)
  }, [])
  const now = Date.now()

  return (
    <div className="overflow-x-auto rounded-[10px] border border-[var(--c-border)] bg-[var(--c-bg-surface)]">
      <table className="w-full text-left text-sm">
        <thead>
          <tr className="text-xs uppercase tracking-wider text-[var(--c-text-secondary)]">
            {COLUMNS.map((column) => (
              <th key={column} scope="col" className={`${CELL} whitespace-nowrap font-semibold`}>
                {column}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {jobs === undefined ? (
            Array.from({ length: 5 }, (_, row) => (
              <tr key={row} data-testid="job-skeleton" className="border-t border-[var(--c-border)]">
                {COLUMNS.map((column) => (
                  <td key={column} className={CELL}>
                    <Skeleton className="h-4 w-20" />
                  </td>
                ))}
              </tr>
            ))
          ) : jobs.length === 0 ? (
            <tr className="border-t border-[var(--c-border)]">
              <td
                colSpan={COLUMNS.length}
                className="px-4 py-10 text-center text-[var(--c-text-secondary)]"
              >
                No jobs found
              </td>
            </tr>
          ) : (
            jobs.map((job) => (
              // The button in the first cell is the keyboard way in; its click bubbles here.
              <tr
                key={job.id}
                data-testid="job-row"
                onClick={() => onSelect(job)}
                className={`cursor-pointer border-t border-[var(--c-border)] hover:bg-[var(--c-bg-elevated)] ${
                  job.id === selectedId ? 'bg-[var(--c-bg-elevated)]' : ''
                }`}
              >
                <td className={CELL}>
                  <button
                    type="button"
                    title={job.id}
                    data-job-id={job.id}
                    aria-label={`Open job ${shortId(job.id)}`}
                    aria-haspopup="dialog"
                    className="whitespace-nowrap font-mono text-[var(--c-text-primary)] hover:underline"
                  >
                    {shortId(job.id)}
                  </button>
                </td>
                <td className={CELL}>
                  <div className={NAME} title={job.source_id}>
                    {job.source_id}
                  </div>
                </td>
                <td className={CELL}>
                  <div className={`${NAME} font-mono`} title={job.target_table}>
                    {job.target_table}
                  </div>
                </td>
                <td className={CELL}>
                  <StatusBadge status={job.status} />
                </td>
                <td className={CELL}>
                  {job.terminal_status ? (
                    <StatusBadge status={job.terminal_status} />
                  ) : (
                    <span className="text-[var(--c-text-secondary)]">—</span>
                  )}
                </td>
                <td className={`${CELL} whitespace-nowrap tabular-nums`}>
                  {duration(job.started_at, job.completed_at)}
                </td>
                <td
                  title={localTime(job.enqueued_at)}
                  className={`${CELL} whitespace-nowrap text-[var(--c-text-secondary)]`}
                >
                  {timeAgo(job.enqueued_at, now)}
                </td>
              </tr>
            ))
          )}
        </tbody>
      </table>
    </div>
  )
}
