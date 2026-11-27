import { BaseEdge, EdgeLabelRenderer, getBezierPath } from '@xyflow/react'
import type { Edge, EdgeProps } from '@xyflow/react'
import { memo } from 'react'
import type { JSX } from 'react'
import type { FlowEdgeData } from '../../types'

function FlowEdgeComponent({
  id,
  sourceX,
  sourceY,
  targetX,
  targetY,
  sourcePosition,
  targetPosition,
  data,
}: EdgeProps<Edge<FlowEdgeData>>): JSX.Element {
  const [path, labelX, labelY] = getBezierPath({
    sourceX,
    sourceY,
    sourcePosition,
    targetX,
    targetY,
    targetPosition,
  })
  const color = data?.color ?? 'var(--c-edge-payload)'
  const label = data?.label

  return (
    <>
      {/* interactionWidth 0: no click target — edge selection arrives in Phase 3. */}
      <BaseEdge
        id={id}
        path={path}
        interactionWidth={0}
        className={data?.active ? 'edge-active' : 'edge-idle'}
        style={{ stroke: color }}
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
