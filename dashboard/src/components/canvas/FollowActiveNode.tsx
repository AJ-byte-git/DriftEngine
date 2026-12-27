import { useReactFlow, useStore, useStoreApi } from '@xyflow/react'
import { useEffect, useRef, useState } from 'react'
import { PIPELINE_NODES } from '../../data/pipeline-layout'
import { DETAIL_PANEL_WIDTH } from './DetailPanel'

interface FollowActiveNodeProps {
  nodeId: string | null // the current step's node, the tracked job's, or the focused one
  request: number // changes on every Play and Step press, or node focus
  panelOpen: boolean
}

const PAN_MS = 300
const MARGIN = 8
// The MiniMap (300 × 90) and its own 15 px margin, bottom-right.
const MINIMAP = { width: 315, height: 105 }

/**
 * Pans (never zooms) so that the given node is visible: the simulation's, the tracked
 * job's, or the one reached with the keyboard. It only acts when `nodeId` or `request`
 * changes, so the user can pan freely in between. Renders nothing; must be a child of
 * <ReactFlow>.
 */
export default function FollowActiveNode({ nodeId, request, panelOpen }: FollowActiveNodeProps): null {
  const { setViewport } = useReactFlow()
  const store = useStoreApi()
  // Read at pan time only: opening the panel by itself must not move the canvas.
  const panelOpenRef = useRef(panelOpen)
  panelOpenRef.current = panelOpen

  // A job can already be there when the page opens (/pipeline?job=…). Wait for the
  // initial fitView, which would undo the pan; later "Fit all" presses do not count.
  const fitted = useStore((s) => s.width > 0 && !s.fitViewQueued)
  const [ready, setReady] = useState(false)
  if (fitted && !ready) setReady(true)

  useEffect(() => {
    if (!ready) return
    const node = PIPELINE_NODES.find((n) => n.id === nodeId)
    if (!node) return
    const { width, height, transform } = store.getState()
    const [x, y, zoom] = transform
    const nodeWidth = node.initialWidth ?? 0
    const nodeHeight = node.initialHeight ?? 0

    const left = node.position.x * zoom + x
    const top = node.position.y * zoom + y
    const right = left + nodeWidth * zoom
    const bottom = top + nodeHeight * zoom
    const visibleWidth = width - (panelOpenRef.current ? DETAIL_PANEL_WIDTH : 0)

    const underMinimap =
      !panelOpenRef.current && right > width - MINIMAP.width && bottom > height - MINIMAP.height
    const offX = underMinimap || left < MARGIN || right > visibleWidth - MARGIN
    const offY = top < MARGIN || bottom > height - MARGIN
    if (!offX && !offY) return

    const still = window.matchMedia('(prefers-reduced-motion: reduce)').matches
    void setViewport(
      {
        x: offX ? visibleWidth / 2 - (node.position.x + nodeWidth / 2) * zoom : x,
        y: offY ? height / 2 - (node.position.y + nodeHeight / 2) * zoom : y,
        zoom,
      },
      { duration: still ? 0 : PAN_MS },
    )
  }, [ready, nodeId, request, setViewport, store])

  return null
}
