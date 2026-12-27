import type { JSX } from 'react'
import type { JobStatus, TerminalStatus } from '../../types'

const COLORS: Readonly<Record<JobStatus | TerminalStatus, string>> = {
  PENDING: 'border-[var(--c-border)] bg-[var(--c-border)] text-[var(--c-text-secondary)]',
  RUNNING:
    'border-[var(--c-border-node-active)] bg-[color-mix(in_srgb,var(--c-border-node-active)_15%,transparent)] text-[var(--c-border-node-active)]',
  SUCCESS:
    'border-[var(--c-success)] bg-[color-mix(in_srgb,var(--c-success)_15%,transparent)] text-[var(--c-success)]',
  FAILED:
    'border-[var(--c-error)] bg-[color-mix(in_srgb,var(--c-error)_15%,transparent)] text-[var(--c-error)]',
  CRASHED:
    'border-[var(--c-edge-error)] bg-[color-mix(in_srgb,var(--c-edge-error)_15%,transparent)] text-[var(--c-edge-error)]',
  DLQ: 'border-[var(--c-error)] bg-[color-mix(in_srgb,var(--c-error)_15%,transparent)] text-[var(--c-error)]',
  PENDING_REVIEW:
    'border-[var(--c-warning)] bg-[color-mix(in_srgb,var(--c-warning)_15%,transparent)] text-[var(--c-warning)]',
  DB_UNAVAILABLE: 'border-[#f97316] bg-[color-mix(in_srgb,#f97316_15%,transparent)] text-[#f97316]',
}

/** A pill for one job status or terminal status. */
export default function StatusBadge({ status }: { status: JobStatus | TerminalStatus }): JSX.Element {
  return (
    <span
      className={`inline-block whitespace-nowrap rounded-full border px-2 text-xs font-semibold ${COLORS[status]}`}
    >
      {status}
    </span>
  )
}
