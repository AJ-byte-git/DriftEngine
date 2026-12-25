import { BaseEdge, EdgeLabelRenderer, getBezierPath, getSmoothStepPath, Position } from '@xyflow/react'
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
    </>
  )
}

export default memo(FlowEdgeComponent)
