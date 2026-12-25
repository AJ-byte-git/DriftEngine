import {
  BaseEdge,
  EdgeLabelRenderer,
  getBezierPath,
  getSmoothStepPath,
  Position,
  useStore,
} from '@xyflow/react'
import type { Edge, EdgeProps } from '@xyflow/react'
import { memo } from 'react'
import type { JSX } from 'react'
import type { FlowEdgeData } from '../../types'

// Edges whose two handles sit on the SAME side (Top → Top, Bottom → Bottom) are
// bypass/back routes: a bezier degenerates into a straight line there, so they
// are drawn as a rounded "bridge" that leaves the handle, runs parallel to the
// node row at this distance (px) beyond the outermost handle, and comes back.
const BRIDGE_OFFSET_TOP = 44 // over the row, e.g. ddl → memory
const BRIDGE_OFFSET_BOTTOM = 170 // under the row; clears the stacked workers (re-queue edge)
const BRIDGE_RADIUS = 16
const INTERACTION_WIDTH = 20
const POPUP_GAP = 8 // screen px between the popup and the edge midpoint
const POPUP_HALF_WIDTH = 128 // half of its max width, plus a margin
const POPUP_HEADROOM = 90 // closer to the top than this, it opens below the edge

const EDGE_TYPE_LABELS: Readonly<Record<string, string>> = {
  payload: 'Payload',
  queue: 'Queue',
  ddl: 'DDL',
  semantic: 'Semantic',
  storage: 'Storage',
  error: 'Error path',
  observability: 'Telemetry',
}

/** Card floating at the midpoint of the selected edge, kept inside the canvas. */
function EdgePopup({ x, y, data }: { x: number; y: number; data: FlowEdgeData }): JSX.Element {
  const [panX, panY, zoom] = useStore((s) => s.transform)
  const width = useStore((s) => s.width)
  const screenX = x * zoom + panX
  const insideX = Math.min(Math.max(screenX, POPUP_HALF_WIDTH), width - POPUP_HALF_WIDTH)
  const shiftedX = x + (insideX - screenX) / zoom
  const below = y * zoom + panY < POPUP_HEADROOM
  const anchorY = y + (below ? POPUP_GAP : -POPUP_GAP) / zoom

  return (
    <EdgeLabelRenderer>
      <div
        role="status"
        className={`nopan pointer-events-auto absolute w-max max-w-[240px] rounded-lg border border-[var(--c-border)] bg-[var(--c-bg-packet-inspector)] px-3 py-2 text-[11px] leading-snug ${
          below ? 'origin-top' : 'origin-bottom'
        }`}
        style={{
          zIndex: 1000, // above the node cards
          // Counter-scaled, so the text stays readable at any zoom level.
          transform: `translate(-50%, ${below ? '0px' : '-100%'}) translate(${shiftedX}px, ${anchorY}px) scale(${1 / zoom})`,
        }}
      >
        <div className="font-semibold text-[var(--c-text-primary)]">
          {EDGE_TYPE_LABELS[data.colorToken ?? ''] ?? 'Edge'} · {data.sourceLabel} → {data.targetLabel}
        </div>
        {data.label ? <div className="mt-1 text-[var(--c-text-secondary)]">{data.label}</div> : null}
      </div>
    </EdgeLabelRenderer>
  )
}

function FlowEdgeComponent({
  id,
  sourceX,
  sourceY,
  targetX,
  targetY,
  sourcePosition,
  targetPosition,
  data,
  selected,
}: EdgeProps<Edge<FlowEdgeData>>): JSX.Element {
  const pathParams = { sourceX, sourceY, sourcePosition, targetX, targetY, targetPosition }
  const [path, labelX, labelY] =
    sourcePosition === targetPosition
      ? getSmoothStepPath({
          ...pathParams,
          borderRadius: BRIDGE_RADIUS,
          offset: sourcePosition === Position.Bottom ? BRIDGE_OFFSET_BOTTOM : BRIDGE_OFFSET_TOP,
        })
      : getBezierPath(pathParams)
  const color = selected ? 'var(--c-selection)' : (data?.color ?? 'var(--c-edge-payload)')
  // A selected edge is solid and 2 px wide; the dash animation stops on it.
  const animation = data?.active ? 'edge-active' : 'edge-idle'
  const label = data?.label

  return (
    <>
      {/* interactionWidth: an invisible wide stroke along the path, so thin
          edges (bridges included) are easy to click. */}
      <BaseEdge
        id={id}
        path={path}
        interactionWidth={INTERACTION_WIDTH}
        className={selected ? undefined : animation}
        style={{
          stroke: color,
          ...(selected || data?.active ? { strokeWidth: 2 } : {}),
          ...(data?.active && data.paused ? { animationPlayState: 'paused' } : {}),
        }}
      />
      {/* Endpoint dots (5 px) stay at full opacity; the dashed path is dimmed. */}
      <circle cx={sourceX} cy={sourceY} r={2.5} fill={color} />
      <circle cx={targetX} cy={targetY} r={2.5} fill={color} />
      {label ? (
        <EdgeLabelRenderer>
          <div
            className="pointer-events-none absolute rounded bg-[var(--c-bg-base)] px-1 text-[10px] leading-tight text-[var(--c-text-secondary)]"
            style={{ transform: `translate(-50%, -50%) translate(${labelX}px, ${labelY}px)` }}
          >
            {label}
          </div>
        </EdgeLabelRenderer>
      ) : null}
      {selected && data ? <EdgePopup x={labelX} y={labelY} data={data} /> : null}
    </>
  )
}

export default memo(FlowEdgeComponent)
