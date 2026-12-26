import { MiniMap, ReactFlow, ReactFlowProvider } from '@xyflow/react'
import type { Edge, EdgeTypes, Node, NodeTypes } from '@xyflow/react'
import { useCallback, useEffect, useMemo, useReducer } from 'react'
import type { JSX } from 'react'
import AgentNode from '../components/canvas/AgentNode'
import ControlsBar from '../components/canvas/ControlsBar'
import DetailPanel from '../components/canvas/DetailPanel'
import FlowEdge from '../components/canvas/FlowEdge'
import FollowActiveNode from '../components/canvas/FollowActiveNode'
import PipelineHeader from '../components/canvas/PipelineHeader'
import ServiceNode from '../components/canvas/ServiceNode'
import SourceNode from '../components/canvas/SourceNode'
import WorkerNode from '../components/canvas/WorkerNode'
import { PIPELINE_EDGES, PIPELINE_NODES } from '../data/pipeline-layout'
import { SCENARIO_OUTCOMES, SCENARIO_STEPS } from '../data/pipeline-scenarios'
import type { CanvasNodeData, FlowEdgeData, NodeVisualState, PlaybackStatus, Scenario } from '../types'

// The canvas opens on the graph section (connectivity_guard … memory) so the
// labels are readable; "Fit all" in the controls bar shows the whole strip.
const INITIAL_FIT_VIEW_OPTIONS = {
  nodes: PIPELINE_NODES.filter((n) => n.data.layer === 'graph').map((n) => ({ id: n.id })),
  padding: 0.02,
}
const MINIMAP_STYLE = { background: 'var(--c-bg-surface)', width: 300, height: 90 }

// ── State ───────────────────────────────────────────────────────────────────
// The job fields are unused until Phase 5.

interface PipelineState {
  selectedNodeId: string | null
  selectedEdgeId: string | null
  playbackStatus: PlaybackStatus
  currentStep: number // -1 = Ready, before Step 0
  animationSpeedMs: number
  activeNodeIds: string[]
  activeEdgeIds: string[]
  visitedNodeIds: string[]
  detailPanelNodeId: string | null // opened by clicking a node
  panelFollowsStep: boolean // opened by Play / Step; wins over detailPanelNodeId
  followRequest: number // bumped by Play / Step, so the camera checks again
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
  | { type: 'PLAY' }
  | { type: 'PAUSE' }
  | { type: 'RESET' }
  | { type: 'STEP' }
  | { type: 'TICK' }
  | { type: 'SET_SPEED'; speedMs: number }

const INITIAL_STATE: PipelineState = {
  selectedNodeId: null,
  selectedEdgeId: null,
  playbackStatus: 'idle',
  currentStep: -1,
  animationSpeedMs: 1200,
  activeNodeIds: [],
  activeEdgeIds: [],
  visitedNodeIds: [],
  detailPanelNodeId: null,
  panelFollowsStep: false,
  followRequest: 0,
  trackedJobId: null,
  jobPollingActive: false,
  selectedScenario: 'flat_json',
}

/** Back to Ready. A panel the user opened on a node stays open. */
function toReady(state: PipelineState): PipelineState {
  return {
    ...state,
    playbackStatus: 'idle',
    currentStep: -1,
    activeNodeIds: [],
    activeEdgeIds: [],
    visitedNodeIds: [],
    panelFollowsStep: false,
  }
}

function toStep(state: PipelineState, index: number): PipelineState {
  const steps = SCENARIO_STEPS[state.selectedScenario]
  const { activeNodeIds, activeEdgeIds } = steps[index]
  const passed = new Set(steps.slice(0, index).flatMap((s) => s.activeNodeIds))
  return {
    ...state,
    currentStep: index,
    activeNodeIds,
    activeEdgeIds,
    visitedNodeIds: [...passed].filter((id) => !activeNodeIds.includes(id)),
  }
}

/** The next step; after the last one, the finished run. */
function advance(state: PipelineState): PipelineState {
  const steps = SCENARIO_STEPS[state.selectedScenario]
  if (state.currentStep < steps.length - 1) return toStep(state, state.currentStep + 1)
  return {
    ...state,
    playbackStatus: 'complete',
    activeNodeIds: [],
    activeEdgeIds: [],
    visitedNodeIds: [...new Set(steps.flatMap((s) => s.activeNodeIds))],
  }
}

/** Play and Step take over the panel; a selection would hide the running edges. */
function takeOver(state: PipelineState): PipelineState {
  return {
    ...state,
    selectedNodeId: null,
    selectedEdgeId: null,
    detailPanelNodeId: null,
    panelFollowsStep: true,
    followRequest: state.followRequest + 1,
  }
}

function pipelineReducer(state: PipelineState, action: PipelineAction): PipelineState {
  switch (action.type) {
    case 'SELECT_NODE':
      return { ...state, selectedNodeId: action.nodeId, selectedEdgeId: null }
    case 'SELECT_EDGE':
      // An edge replaces the node selection, so the node panel closes too.
      return {
        ...state,
        selectedEdgeId: action.edgeId,
        selectedNodeId: null,
        detailPanelNodeId: null,
        panelFollowsStep: false,
      }
    case 'DESELECT':
      return { ...state, selectedNodeId: null, selectedEdgeId: null }
    case 'OPEN_DETAIL':
      return { ...state, detailPanelNodeId: action.nodeId, panelFollowsStep: false }
    case 'CLOSE_DETAIL':
      return { ...state, detailPanelNodeId: null, panelFollowsStep: false }
    case 'SET_SCENARIO':
      // Another scenario starts from an idle canvas.
      return { ...toReady(state), selectedScenario: action.scenario }
    case 'PLAY': {
      if (state.playbackStatus === 'playing') return state
      // Play after the last step replays; from Ready it shows Step 0 at once.
      const restart = state.playbackStatus === 'idle' || state.playbackStatus === 'complete'
      const next = takeOver(state)
      return { ...(restart ? toStep(next, 0) : next), playbackStatus: 'playing' }
    }
    case 'PAUSE':
      return state.playbackStatus === 'playing' ? { ...state, playbackStatus: 'paused' } : state
    case 'STEP':
      if (state.playbackStatus === 'playing' || state.playbackStatus === 'complete') return state
      return advance({ ...takeOver(state), playbackStatus: 'paused' })
    case 'TICK':
      return state.playbackStatus === 'playing' ? advance(state) : state
    case 'RESET':
      return toReady(state)
    case 'SET_SPEED':
      return { ...state, animationSpeedMs: action.speedMs }
  }
}

/** Pipeline canvas: navigation, selection and simulated runs. No API calls. */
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

  const { playbackStatus, currentStep, animationSpeedMs } = state
  const steps = SCENARIO_STEPS[state.selectedScenario]
  const step = currentStep >= 0 ? steps[currentStep] : null
  const stepNodeId = step?.activeNodeIds[0] ?? null
  const panelNodeId = state.panelFollowsStep ? stepNodeId : state.detailPanelNodeId

  useEffect(() => {
    if (playbackStatus !== 'playing') return
    const id = setInterval(() => dispatch({ type: 'TICK' }), animationSpeedMs)
    return () => clearInterval(id)
  }, [playbackStatus, animationSpeedMs])

  // Only changed items get a new object; React Flow keeps the rest as is.
  const nodes = useMemo<Node<CanvasNodeData>[]>(() => {
    const outcome = playbackStatus === 'complete' ? SCENARIO_OUTCOMES[state.selectedScenario] : {}
    const visualState = (id: string): NodeVisualState => {
      if (id === outcome.successNodeId) return 'success'
      if (id === outcome.errorNodeId) return 'error'
      if (state.activeNodeIds.includes(id)) return 'active'
      return state.visitedNodeIds.includes(id) ? 'visited' : 'idle'
    }
    return PIPELINE_NODES.map((n) => {
      const visual = visualState(n.id)
      const selected = n.id === state.selectedNodeId
      if (visual === 'idle' && !selected) return n
      return { ...n, data: { ...n.data, visualState: visual, selected } }
    })
  }, [
    playbackStatus,
    state.selectedScenario,
    state.activeNodeIds,
    state.visitedNodeIds,
    state.selectedNodeId,
  ])
  const edges = useMemo<Edge<FlowEdgeData>[]>(
    () =>
      PIPELINE_EDGES.map((e) => {
        const selected = e.id === state.selectedEdgeId
        const active = state.activeEdgeIds.includes(e.id)
        if (!selected && !active) return e
        const paused = playbackStatus === 'paused'
        return {
          ...e,
          selected,
          ...(active && e.data ? { data: { ...e.data, active, paused } } : {}),
        }
      }),
    [playbackStatus, state.activeEdgeIds, state.selectedEdgeId],
  )

  const clearSelection = useCallback((): void => {
    dispatch({ type: 'DESELECT' })
    dispatch({ type: 'CLOSE_DETAIL' })
  }, [])

  // On the window: a button that becomes disabled drops focus to <body>.
  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent): void => {
      if (event.key === 'Escape') clearSelection()
    }
    window.addEventListener('keydown', onKeyDown)
    return () => window.removeEventListener('keydown', onKeyDown)
  }, [clearSelection])

  return (
    <ReactFlowProvider>
      <div className="flex h-full flex-col bg-[var(--c-bg-base)]">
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
            <FollowActiveNode
              nodeId={stepNodeId}
              request={state.followRequest}
              panelOpen={panelNodeId !== null}
            />
          </ReactFlow>
          <DetailPanel
            nodeId={panelNodeId}
            step={step}
            stepNumber={currentStep}
            onClose={clearSelection}
          />
        </div>

        <ControlsBar
          playbackStatus={playbackStatus}
          currentStep={currentStep}
          lastStep={steps.length - 1}
          stepLabel={step?.label ?? null}
          speedMs={animationSpeedMs}
          onPlay={() => dispatch({ type: 'PLAY' })}
          onPause={() => dispatch({ type: 'PAUSE' })}
          onStep={() => dispatch({ type: 'STEP' })}
          onReset={() => dispatch({ type: 'RESET' })}
          onSpeedChange={(speedMs) => dispatch({ type: 'SET_SPEED', speedMs })}
        />
      </div>
    </ReactFlowProvider>
  )
}
