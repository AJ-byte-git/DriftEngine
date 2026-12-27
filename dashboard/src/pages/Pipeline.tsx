import { MiniMap, ReactFlow, ReactFlowProvider } from '@xyflow/react'
import type { Edge, EdgeTypes, Node, NodeTypes } from '@xyflow/react'
import { useCallback, useEffect, useMemo, useReducer, useState } from 'react'
import type { FocusEvent, JSX, KeyboardEvent } from 'react'
import { useSearchParams } from 'react-router-dom'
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
import { deriveJobView, describeJob } from '../data/pipeline-tracking'
import { isFinished, useJobPolling } from '../hooks/useJobPolling'
import type { CanvasNodeData, FlowEdgeData, NodeVisualState, PlaybackStatus, Scenario } from '../types'

// The canvas opens on the graph section (connectivity_guard … memory) so the
// labels are readable; "Fit all" in the controls bar shows the whole strip.
const INITIAL_FIT_VIEW_OPTIONS = {
  nodes: PIPELINE_NODES.filter((n) => n.data.layer === 'graph').map((n) => ({ id: n.id })),
  padding: 0.02,
}
const MINIMAP_STYLE = { background: 'var(--c-bg-surface)', width: 300, height: 90 }
// React Flow's own node description speaks of moving and deleting, which this canvas has not.
const NODE_KEY_HELP = 'Press Enter or Space to open the details, Escape to close them.'
const ARIA_LABELS = {
  'node.a11yDescription.default': NODE_KEY_HELP,
  'node.a11yDescription.keyboardDisabled': NODE_KEY_HELP,
}

/** The canvas node that is the event's own target, not merely around it. */
function focusedNode(target: EventTarget): HTMLElement | null {
  return target instanceof HTMLElement && target.classList.contains('react-flow__node')
    ? target
    : null
}

// ── State ───────────────────────────────────────────────────────────────────
// Simulation, selection and panel. A tracked job is not in here: its id is in the
// URL (?job=) and the canvas is derived from the latest response.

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
  panelFollowsStep: boolean // opened by Play / Step / tracking; wins over detailPanelNodeId
  detailRequest: number // bumped when the user opens a node, so the panel takes the focus
  followRequest: number // bumped by Play / Step, so the camera checks again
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
  | { type: 'TRACK' }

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
  detailRequest: 0,
  followRequest: 0,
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

/** Play, Step and tracking take over the panel; a selection would hide the running edges. */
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
      return {
        ...state,
        detailPanelNodeId: action.nodeId,
        panelFollowsStep: false,
        detailRequest: state.detailRequest + 1,
      }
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
    case 'TRACK':
      return takeOver(toReady(state))
  }
}

/** Pipeline canvas: navigation, selection, simulated runs and live job tracking. */
export default function Pipeline(): JSX.Element {
  const [state, dispatch] = useReducer(pipelineReducer, INITIAL_STATE)
  // The last node reached with the keyboard, for the camera to bring into view.
  const [keyboardFocus, setKeyboardFocus] = useState<{ nodeId: string | null; count: number }>({
    nodeId: null,
    count: 0,
  })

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

  const [searchParams, setSearchParams] = useSearchParams()
  const jobId = searchParams.get('job')?.trim() || null
  const { job, error: jobError, refetch: refetchJob } = useJobPolling(jobId)
  // An unknown job leaves the page as if nothing was tracked, plus the message.
  const tracking = jobId !== null && jobError?.kind !== 'not_found'
  const jobView = useMemo(() => (tracking && job ? deriveJobView(job) : null), [tracking, job])
  const finishedJob = job && isFinished(job) ? job : null

  const followedNodeId = tracking ? (jobView?.focusNodeId ?? null) : (step?.activeNodeIds[0] ?? null)
  const panelNodeId = state.panelFollowsStep ? followedNodeId : state.detailPanelNodeId

  // Tracking starts from, and stopping returns to, an idle canvas.
  useEffect(() => {
    dispatch({ type: tracking ? 'TRACK' : 'RESET' })
  }, [tracking, jobId])

  const trackJob = (id: string): void => {
    if (id === jobId) refetchJob()
    else setSearchParams({ job: id })
  }

  useEffect(() => {
    if (playbackStatus !== 'playing') return
    const id = setInterval(() => dispatch({ type: 'TICK' }), animationSpeedMs)
    return () => clearInterval(id)
  }, [playbackStatus, animationSpeedMs])

  // Only changed items get a new object; React Flow keeps the rest as is.
  const nodes = useMemo<Node<CanvasNodeData>[]>(() => {
    const outcome = playbackStatus === 'complete' ? SCENARIO_OUTCOMES[state.selectedScenario] : {}
    const visualState = (id: string): NodeVisualState => {
      if (tracking) return jobView?.nodeStates.get(id) ?? 'idle'
      if (id === outcome.successNodeId) return 'success'
      if (id === outcome.errorNodeId) return 'error'
      if (state.activeNodeIds.includes(id)) return 'active'
      return state.visitedNodeIds.includes(id) ? 'visited' : 'idle'
    }
    return PIPELINE_NODES.map((n) => {
      const visual = visualState(n.id)
      const selected = n.id === state.selectedNodeId
      if (visual === 'idle' && !selected) return n
      const badge =
        n.id === 'healing' && jobView && jobView.healingCount > 0
          ? `×${jobView.healingCount}`
          : undefined
      return {
        ...n,
        domAttributes: { ...n.domAttributes, 'aria-pressed': selected },
        data: { ...n.data, visualState: visual, selected, badge },
      }
    })
  }, [
    tracking,
    jobView,
    playbackStatus,
    state.selectedScenario,
    state.activeNodeIds,
    state.visitedNodeIds,
    state.selectedNodeId,
  ])
  const edges = useMemo<Edge<FlowEdgeData>[]>(() => {
    const activeEdgeIds = tracking ? (jobView?.activeEdgeIds ?? []) : state.activeEdgeIds
    const paused = !tracking && playbackStatus === 'paused'
    return PIPELINE_EDGES.map((e) => {
      const selected = e.id === state.selectedEdgeId
      const active = activeEdgeIds.includes(e.id)
      if (!selected && !active) return e
      return {
        ...e,
        selected,
        ...(active && e.data ? { data: { ...e.data, active, paused } } : {}),
      }
    })
  }, [tracking, jobView, playbackStatus, state.activeEdgeIds, state.selectedEdgeId])

  let trackingText: string | null = null
  if (tracking) trackingText = job && jobView ? describeJob(job, jobView) : 'Loading job…'

  const openNode = (nodeId: string): void => {
    dispatch({ type: 'SELECT_NODE', nodeId })
    dispatch({ type: 'OPEN_DETAIL', nodeId })
  }

  const onCanvasKeyDown = (event: KeyboardEvent<HTMLDivElement>): void => {
    const nodeId = focusedNode(event.target)?.dataset.id
    if (!nodeId || (event.key !== 'Enter' && event.key !== ' ')) return
    event.preventDefault() // Space would otherwise also click what gets the focus next
    openNode(nodeId)
  }

  const onCanvasFocus = (event: FocusEvent<HTMLDivElement>): void => {
    const node = focusedNode(event.target)
    if (!node?.matches(':focus-visible')) return // a mouse click must not move the canvas
    const nodeId = node.dataset.id ?? null
    setKeyboardFocus(({ count }) => ({ nodeId, count: count + 1 }))
  }

  const clearSelection = useCallback((): void => {
    dispatch({ type: 'DESELECT' })
    dispatch({ type: 'CLOSE_DETAIL' })
  }, [])

  // On the window: a button that becomes disabled drops focus to <body>.
  useEffect(() => {
    const onKeyDown = (event: globalThis.KeyboardEvent): void => {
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
          jobId={jobId}
          tracking={tracking}
          finishedJob={finishedJob}
          onTrack={trackJob}
          onStopTracking={() => setSearchParams({}, { replace: true })}
        />

        <div className="relative min-h-0 flex-1 overflow-hidden">
          {jobError ? (
            <p
              role="alert"
              className={`absolute left-1/2 top-3 z-20 max-w-[60%] -translate-x-1/2 break-words rounded-md border bg-[var(--c-bg-surface)] px-3 py-2 text-sm ${
                jobError.kind === 'not_found'
                  ? 'border-red-800 text-red-300'
                  : 'border-amber-700 text-amber-300'
              }`}
            >
              {jobError.message}
              {jobError.kind === 'unavailable' ? ' Retrying…' : ''}
            </p>
          ) : null}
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
            aria-label="DriftEngine pipeline architecture diagram"
            tabIndex={0}
            ariaLabelConfig={ARIA_LABELS}
            // Nodes are Tab stops in data order. Edges are not: React Flow puts all of
            // them before the first node.
            edgesFocusable={false}
            // The camera below does this, and knows about the panel and the MiniMap.
            autoPanOnNodeFocus={false}
            onKeyDown={onCanvasKeyDown}
            onFocus={onCanvasFocus}
            onNodeClick={(_, node) => openNode(node.id)}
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
              nodeId={followedNodeId}
              request={state.followRequest}
              panelOpen={panelNodeId !== null}
            />
            <FollowActiveNode
              nodeId={keyboardFocus.nodeId}
              request={keyboardFocus.count}
              panelOpen={panelNodeId !== null}
            />
          </ReactFlow>
          <DetailPanel
            nodeId={panelNodeId}
            focusRequest={state.detailRequest}
            step={step}
            stepNumber={currentStep}
            endedJob={jobView && panelNodeId === jobView.focusNodeId ? finishedJob : null}
            onClose={clearSelection}
          />
        </div>

        <ControlsBar
          playbackStatus={playbackStatus}
          currentStep={currentStep}
          lastStep={steps.length - 1}
          stepLabel={step?.label ?? null}
          speedMs={animationSpeedMs}
          trackingText={trackingText}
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
