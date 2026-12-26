import type { JSX } from 'react'
import type { JobRecord, JobStatus, TerminalStatus } from '../types'

const COLORS: Readonly<Record<JobStatus | TerminalStatus, string>> = {
  PENDING: 'border-gray-700 text-gray-300',
  RUNNING: 'border-blue-700 bg-blue-900/50 text-blue-300',
  SUCCESS: 'border-green-700 bg-green-900/50 text-green-300',
  FAILED: 'border-red-700 bg-red-900/50 text-red-300',
  CRASHED: 'border-red-700 bg-red-900/50 text-red-300',
  DLQ: 'border-red-700 bg-red-900/50 text-red-300',
  PENDING_REVIEW: 'border-amber-700 bg-amber-900/50 text-amber-300',
  DB_UNAVAILABLE: 'border-orange-700 bg-orange-900/50 text-orange-300',
}

/** The outcome when the job has one, else its status. */
export default function JobStatusBadge({ job }: { job: JobRecord }): JSX.Element {
  const status = job.terminal_status ?? job.status
  return (
    <span className={`whitespace-nowrap rounded border px-2 py-0.5 text-xs font-semibold ${COLORS[status]}`}>
      {status}
    </span>
  )
}
