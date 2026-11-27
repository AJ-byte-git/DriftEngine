import { Controls, MiniMap, ReactFlow } from '@xyflow/react'
import type { EdgeTypes, NodeTypes } from '@xyflow/react'
import { useMemo } from 'react'
import type { JSX } from 'react'
import AgentNode from '../components/canvas/AgentNode'
import FlowEdge from '../components/canvas/FlowEdge'
import ServiceNode from '../components/canvas/ServiceNode'
import SourceNode from '../components/canvas/SourceNode'
import WorkerNode from '../components/canvas/WorkerNode'
import { PIPELINE_EDGES, PIPELINE_NODES } from '../data/pipeline-layout'

/**
 * Pipeline canvas — Phase 2: static and read-only. No selection wiring, no
 * detail panel, no animation, no API calls.
 */
export default function Pipeline(): JSX.Element {
  // Stable references: inline objects make React Flow re-create every node/edge.
  const nodeTypes = useMemo<NodeTypes>(
    () => ({
      agentNode: AgentNode,
      serviceNode: ServiceNode,
      workerNode: WorkerNode,
      sourceNode: SourceNode,
    }),
    [],
  )
  const edgeTypes = useMemo<EdgeTypes>(() => ({ flowEdge: FlowEdge }), [])

  return (
    <div className="bg-[var(--c-bg-base)]" style={{ width: '100%', height: '100%' }}>
      <ReactFlow
        nodes={PIPELINE_NODES}
        edges={PIPELINE_EDGES}
        nodeTypes={nodeTypes}
        edgeTypes={edgeTypes}
        fitView
        nodesDraggable={false}
        nodesConnectable={false}
        elementsSelectable
        minZoom={0.1}
        attributionPosition="top-left"
      >
        {/* No <Background />: the canvas is the plain --c-bg-base black, no grid. */}
        <MiniMap position="bottom-right" pannable zoomable style={{ background: 'var(--c-bg-surface)' }} />
        <Controls position="bottom-left" showInteractive={false} />
      </ReactFlow>
    </div>
  )
}
