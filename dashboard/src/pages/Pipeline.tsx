import { MiniMap, ReactFlow, ReactFlowProvider } from '@xyflow/react'
import type { Edge, EdgeTypes, Node, NodeTypes } from '@xyflow/react'
import { useMemo, useReducer } from 'react'
import type { JSX, KeyboardEvent } from 'react'
import AgentNode from '../components/canvas/AgentNode'
import ControlsBar from '../components/canvas/ControlsBar'
import DetailPanel from '../components/canvas/DetailPanel'
import FlowEdge from '../components/canvas/FlowEdge'
import PipelineHeader from '../components/canvas/PipelineHeader'
import ServiceNode from '../components/canvas/ServiceNode'
import SourceNode from '../components/canvas/SourceNode'
import WorkerNode from '../components/canvas/WorkerNode'
import { PIPELINE_EDGES, PIPELINE_NODES } from '../data/pipeline-layout'
import type { CanvasNodeData, FlowEdgeData, PlaybackStatus, Scenario } from '../types'

// The canvas opens on the graph section (connectivity_guard … memory) so the
// labels are readable; "Fit all" in the controls bar shows the whole strip.
const INITIAL_FIT_VIEW_OPTIONS = {
  nodes: PIPELINE_NODES.filter((n) => n.data.layer === 'graph').map((n) => ({ id: n.id })),
  padding: 0.02,
}
const MINIMAP_STYLE = { background: 'var(--c-bg-surface)', width: 300, height: 90 }

// ── State ───────────────────────────────────────────────────────────────────
// The playback and job fields are unused until Phases 4 and 5.

interface PipelineState {
  selectedNodeId: string | null
  selectedEdgeId: string | null
  playbackStatus: PlaybackStatus
  currentStep: number
  animationSpeedMs: number
  activeNodeIds: string[]
  activeEdgeIds: string[]
  visitedNodeIds: string[]
  detailPanelNodeId: string | null
  trackedJobId: string | null
  jobPollingActive: boolean
  selectedScenario: Scenario
}

type PipelineAction =
  | { type: 'SELECT_NODE'; nodeId: string }
  | { type: 'SELECT_EDGE'; edgeId: string }
  | { type: 'DESELECT' }
  | { type: 'OPEN_DETAIL'; nodeId: string }
  | { type: 'CLOSE_DETAIL' }
  | { type: 'SET_SCENARIO'; scenario: Scenario }

const INITIAL_STATE: PipelineState = {
  selectedNodeId: null,
  selectedEdgeId: null,
  playbackStatus: 'idle',
  currentStep: 0,
  animationSpeedMs: 1200,
  activeNodeIds: [],
  activeEdgeIds: [],
  visitedNodeIds: [],
  detailPanelNodeId: null,
  trackedJobId: null,
  jobPollingActive: false,
  selectedScenario: 'flat_json',
}

function pipelineReducer(state: PipelineState, action: PipelineAction): PipelineState {
  switch (action.type) {
    case 'SELECT_NODE':
      return { ...state, selectedNodeId: action.nodeId, selectedEdgeId: null }
    case 'SELECT_EDGE':
      // An edge replaces the node selection, so the node panel closes too.
      return { ...state, selectedEdgeId: action.edgeId, selectedNodeId: null, detailPanelNodeId: null }
    case 'DESELECT':
      return { ...state, selectedNodeId: null, selectedEdgeId: null }
    case 'OPEN_DETAIL':
      return { ...state, detailPanelNodeId: action.nodeId }
    case 'CLOSE_DETAIL':
      return { ...state, detailPanelNodeId: null }
    case 'SET_SCENARIO':
      // Another scenario starts from an idle canvas.
      return {
        ...state,
        selectedScenario: action.scenario,
        playbackStatus: 'idle',
        currentStep: 0,
        activeNodeIds: [],
        activeEdgeIds: [],
        visitedNodeIds: [],
      }
  }
}

/** Pipeline canvas: navigation and selection. No playback, no API calls. */
export default function Pipeline(): JSX.Element {
  const [state, dispatch] = useReducer(pipelineReducer, INITIAL_STATE)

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

  // Only the selected item gets a new object; React Flow keeps the rest as is.
  const nodes = useMemo<Node<CanvasNodeData>[]>(
    () =>
      PIPELINE_NODES.map((n) =>
        n.id === state.selectedNodeId ? { ...n, data: { ...n.data, visualState: 'selected' } } : n,
      ),
    [state.selectedNodeId],
  )
  const edges = useMemo<Edge<FlowEdgeData>[]>(
    () => PIPELINE_EDGES.map((e) => (e.id === state.selectedEdgeId ? { ...e, selected: true } : e)),
    [state.selectedEdgeId],
  )

  const clearSelection = (): void => {
    dispatch({ type: 'DESELECT' })
    dispatch({ type: 'CLOSE_DETAIL' })
  }

  const handleKeyDown = (event: KeyboardEvent<HTMLDivElement>): void => {
    if (event.key === 'Escape') clearSelection()
  }

  return (
    <ReactFlowProvider>
      <div
        className="flex h-full flex-col bg-[var(--c-bg-base)] outline-none"
        tabIndex={0}
        onKeyDown={handleKeyDown}
      >
        <PipelineHeader
          scenario={state.selectedScenario}
          onScenarioChange={(scenario) => dispatch({ type: 'SET_SCENARIO', scenario })}
        />

        <div className="relative min-h-0 flex-1 overflow-hidden">
          <ReactFlow
            nodes={nodes}
            edges={edges}
            nodeTypes={nodeTypes}
            edgeTypes={edgeTypes}
            fitView
            fitViewOptions={INITIAL_FIT_VIEW_OPTIONS}
            nodesDraggable={false}
            nodesConnectable={false}
            elementsSelectable
            minZoom={0.1}
            attributionPosition="top-left"
            onNodeClick={(_, node) => {
              dispatch({ type: 'SELECT_NODE', nodeId: node.id })
              dispatch({ type: 'OPEN_DETAIL', nodeId: node.id })
            }}
            onEdgeClick={(_, edge) => dispatch({ type: 'SELECT_EDGE', edgeId: edge.id })}
            onPaneClick={clearSelection}
          >
            {/* No <Background />: the canvas is the plain --c-bg-base black, no grid. */}
            <MiniMap
              position="bottom-right"
              pannable
              zoomable
              style={MINIMAP_STYLE}
              nodeColor="var(--c-text-disabled)"
              maskColor="color-mix(in srgb, var(--c-bg-base) 70%, transparent)"
            />
          </ReactFlow>
          <DetailPanel nodeId={state.detailPanelNodeId} onClose={clearSelection} />
        </div>

        <ControlsBar playbackStatus={state.playbackStatus} currentStep={state.currentStep} />
      </div>
    </ReactFlowProvider>
  )
}
