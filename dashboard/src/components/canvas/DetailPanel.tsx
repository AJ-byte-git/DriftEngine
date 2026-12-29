import { X } from 'lucide-react'
import { useCallback, useRef, useState } from 'react'
import type { JSX } from 'react'
import { NODE_DETAILS } from '../../data/pipeline-details'
import {
  EDGE_TYPE_LABELS,
  LAYER_LABELS,
  PIPELINE_EDGES,
  PIPELINE_NODES,
} from '../../data/pipeline-layout'
import { useDialogFocus } from '../../hooks/useDialogFocus'
import type { BuildStatus, JobRecord, ScenarioStep } from '../../types'
import JobStatusBadge from '../JobStatusBadge'
import { resolveCanvasIcon } from './icons'

/** The panel is `w-80`; the camera keeps the active node out from under it. */
export const DETAIL_PANEL_WIDTH = 320

interface DetailPanelProps {
  nodeId: string | null
  /** Changes when the user opens a node: the panel then takes the focus. */
  focusRequest: number
  /** The simulation step being shown, or null outside a simulation. */
  step: ScenarioStep | null
  stepNumber: number
  /** The finished job, when this is the node it ended at. */
  endedJob: JobRecord | null
  onClose: () => void
}

const STATUS_BADGES: Readonly<Record<BuildStatus, { text: string; color: string }>> = {
  built: { text: 'Built', color: 'border-[var(--c-success)] text-[var(--c-success)]' },
  partial: { text: 'Partly built', color: 'border-[var(--c-warning)] text-[var(--c-warning)]' },
  planned: {
    text: 'Planned',
    color: 'border-[var(--c-text-secondary)] text-[var(--c-text-secondary)]',
  },
}

const HEADING = 'text-xs font-semibold uppercase tracking-wider text-[var(--c-text-secondary)]'
const BADGE = 'rounded border px-2 text-xs'

/**
 * Node information, sliding in over the right edge of the canvas (it does not
 * push the canvas). Hidden while `nodeId` is null. During a simulation it also
 * shows the current step's note, and on a tracked job's last node the outcome.
 * A non-modal dialog: the canvas stays usable beside it.
 */
export default function DetailPanel({
  nodeId,
  focusRequest,
  step,
  stepNumber,
  endedJob,
  onClose,
}: DetailPanelProps): JSX.Element {
  // Keep showing the last node while the panel slides out.
  const [shownId, setShownId] = useState(nodeId)
  if (nodeId !== null && nodeId !== shownId) setShownId(nodeId)

  const node = PIPELINE_NODES.find((n) => n.id === shownId)
  const detail = node ? NODE_DETAILS[node.id] : undefined
  const Icon = node ? resolveCanvasIcon(node.data.icon) : null
  const open = nodeId !== null
  // The text of the edge popups, which open only on a click: this is the keyboard's way to it.
  const connections = PIPELINE_EDGES.filter((e) => e.source === shownId || e.target === shownId)

  const closeRef = useRef<HTMLButtonElement>(null)
  const nodeElement = useCallback(
    () => document.querySelector<HTMLElement>(`.react-flow__node[data-id="${shownId}"]`),
    [shownId],
  )
  const dialog = useDialogFocus({
    open,
    request: focusRequest,
    initialRef: closeRef,
    fallback: nodeElement,
  })

  return (
    <div
      {...dialog}
      role="dialog"
      aria-label="Node details"
      // Visibility is only transitioned on the way out, so the focus can move in at once.
      className={`absolute inset-y-0 right-0 z-10 w-80 overflow-y-auto border-l border-[var(--c-border)] bg-[var(--c-bg-surface)] duration-200 ease-out motion-reduce:transition-none ${
        open
          ? 'visible translate-x-0 transition-transform'
          : 'invisible translate-x-full transition-[transform,visibility]'
      }`}
    >
      {node && detail && Icon ? (
        <div className="space-y-5 p-5">
          <div className="flex items-start justify-between gap-3">
            <Icon size={32} className="text-[var(--c-text-secondary)]" aria-hidden="true" />
            <button
              ref={closeRef}
              type="button"
              onClick={onClose}
              aria-label="Close details"
              title="Close (Esc)"
              className="rounded p-1 text-[var(--c-text-secondary)] hover:bg-[var(--c-bg-elevated)] hover:text-white"
            >
              <X size={18} />
            </button>
          </div>

          <div>
            <h2 className="break-words text-xl font-semibold text-white">{node.data.label}</h2>
            <p className="mt-1 text-sm text-[var(--c-text-secondary)]">{node.data.sublabel}</p>
            <div className="mt-3 flex flex-wrap gap-2">
              <span className={`${BADGE} border-[var(--c-border)] text-[var(--c-text-primary)]`}>
                {LAYER_LABELS[node.data.layer]}
              </span>
              <span className={`${BADGE} ${STATUS_BADGES[detail.status].color}`}>
                {STATUS_BADGES[detail.status].text}
              </span>
            </div>
          </div>

          {step ? (
            <section
              aria-live="polite"
              className="rounded-md border border-[var(--c-border-node-active)] bg-[var(--c-bg-node-active)] p-3"
            >
              <h3 className={HEADING}>
                Step {stepNumber} · {step.label}
              </h3>
              <p className="mt-2 break-words text-sm text-[var(--c-text-primary)]">{step.detailNote}</p>
            </section>
          ) : null}

          {endedJob ? (
            <section
              aria-live="polite"
              className="rounded-md border border-[var(--c-border)] bg-[var(--c-bg-elevated)] p-3"
            >
              <div className="flex items-center justify-between gap-2">
                <h3 className={HEADING}>Job ended here</h3>
                <JobStatusBadge job={endedJob} />
              </div>
              <p className="mt-2 break-words text-sm text-[var(--c-text-primary)]">
                {endedJob.terminal_reason ??
                  (endedJob.status === 'SUCCESS' ? 'Finished successfully.' : 'No reason given.')}
              </p>
            </section>
          ) : null}

          <section>
            <h3 className={HEADING}>Responsibility</h3>
            <p className="mt-2 text-sm text-[var(--c-text-primary)]">{detail.responsibility}</p>
            {detail.note ? (
              <p className="mt-2 text-sm text-[var(--c-text-secondary)]">{detail.note}</p>
            ) : null}
          </section>

          {connections.length > 0 ? (
            <section>
              <h3 className={HEADING}>Connections</h3>
              <ul className="mt-2 space-y-1 text-sm">
                {connections.map(({ id, data }) => (
                  <li key={id}>
                    <span className="text-[var(--c-text-primary)]">
                      {data?.sourceLabel} → {data?.targetLabel}
                    </span>{' '}
                    <span className="text-[var(--c-text-secondary)]">
                      {EDGE_TYPE_LABELS[data?.colorToken ?? ''] ?? 'Edge'}
                      {data?.label ? `: ${data.label}` : ''}
                    </span>
                  </li>
                ))}
              </ul>
            </section>
          ) : null}

          <section>
            <h3 className={HEADING}>{detail.files.length > 1 ? 'Files' : 'File'}</h3>
            {detail.files.length > 0 ? (
              <ul className="mt-2 space-y-1">
                {detail.files.map((file) => (
                  <li key={file} className="break-all font-mono text-xs text-[var(--c-text-primary)]">
                    {file}
                  </li>
                ))}
              </ul>
            ) : (
              <p className="mt-2 text-sm text-[var(--c-text-secondary)]">No file yet.</p>
            )}
          </section>
        </div>
      ) : null}
    </div>
  )
}
