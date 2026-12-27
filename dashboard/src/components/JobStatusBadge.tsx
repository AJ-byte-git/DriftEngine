import type { JSX } from 'react'
import type { JobRecord } from '../types'
import StatusBadge from './jobs/StatusBadge'

/** The outcome when the job has one, else its status. */
export default function JobStatusBadge({ job }: { job: JobRecord }): JSX.Element {
  return <StatusBadge status={job.terminal_status ?? job.status} />
}
