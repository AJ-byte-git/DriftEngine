// Pipeline canvas data: node positions, nodes and edges.
//
// The node and edge lists live in ./pipeline-graph.json — the single source of
// truth, shared with scripts/compute-layout.mjs. The graph-layer edges mirror
// the routing in app/graph/supervisor.py (route_after_* + build_graph()).
//
// NODE_POSITIONS below is GENERATED. To regenerate after adding, removing or
// re-wiring nodes (dagre is a devDependency and is used only by the script):
//
//   cd dashboard
//   node scripts/compute-layout.mjs --write   # rewrites the literal below
//
// (without --write it only prints the literal). Spacing is tuned with the
// commented constants at the top of the script. Never import dagre from src/.

import type { Edge, Node } from '@xyflow/react'
import type {
  CanvasNodeData,
  FlowEdgeData,
  NodeLayer,
  SourceHandleId,
  TargetHandleId,
} from '../types'
import { NODE_DETAILS } from './pipeline-details'
import graph from './pipeline-graph.json'

export const NODE_POSITIONS: Record<string, { x: number; y: number }> = {
  'src-a': { x: 0, y: 0 },
  'src-b': { x: 0, y: 132 },
  'src-c': { x: 0, y: 264 },
  'source-router': { x: 236, y: 132 },
  'rate-limiter': { x: 530, y: 132 },
  'idempotency': { x: 766, y: 132 },
  'backpressure': { x: 1002, y: 132 },
  'redis-stream': { x: 1264, y: 132 },
  'worker-1': { x: 1542, y: 0 },
  'worker-2': { x: 1542, y: 132 },
  'worker-n': { x: 1542, y: 264 },
  'conn-guard': { x: 1794, y: 132 },
  'inspector': { x: 2088, y: 132 },
  'semantic': { x: 2423, y: 0 },
  'ddl': { x: 2757, y: 0 },
  'validation': { x: 3014, y: 0 },
  'execution': { x: 3276, y: 132 },
  'healing': { x: 3580, y: 264 },
  'memory': { x: 3838, y: 132 },
  'pg-primary': { x: 3557, y: 476 },
  'read-pool': { x: 3838, y: 476 },
  'redis-store': { x: 1133, y: 476 },
  'otel': { x: 2423, y: 476 },
  'prometheus': { x: 2693, y: 476 },
  'grafana': { x: 2963, y: 476 },
}

// ── Validation of the JSON catalogue (it is untyped at the import boundary) ──

const NODE_LAYERS: readonly NodeLayer[] = [
  'ingestion',
  'gateway',
  'queue',
  'graph',
  'storage',
  'observability',
]

function isNodeLayer(value: string): value is NodeLayer {
  return (NODE_LAYERS as readonly string[]).includes(value)
}

const NODE_TYPES = ['agentNode', 'serviceNode', 'workerNode', 'sourceNode'] as const
type PipelineNodeType = (typeof NODE_TYPES)[number]

function isNodeType(value: string): value is PipelineNodeType {
  return (NODE_TYPES as readonly string[]).includes(value)
}

/** Edge colour tokens → the --c-edge-* CSS variable (index.css :root). */
const EDGE_COLORS: Record<string, string> = {
  payload: 'var(--c-edge-payload)',
  queue: 'var(--c-edge-queue)',
  ddl: 'var(--c-edge-ddl)',
  semantic: 'var(--c-edge-semantic)',
  storage: 'var(--c-edge-storage)',
  error: 'var(--c-edge-error)',
  observability: 'var(--c-edge-observability)',
}

function isSourceHandle(value: string): value is SourceHandleId {
  return value === 's-top' || value === 's-bottom'
}

function isTargetHandle(value: string): value is TargetHandleId {
  return value === 't-top' || value === 't-bottom'
}

export const LAYER_LABELS: Readonly<Record<NodeLayer, string>> = {
  ingestion: 'Ingestion',
  gateway: 'Gateway',
  queue: 'Queue',
  graph: 'Graph engine',
  storage: 'Storage',
  observability: 'Observability',
}

/** Node size in px — the NodeCard contract (agent doc §4.2). */
const NODE_WIDTH = 180
const NODE_HEIGHT = 72

export const PIPELINE_NODES: Node<CanvasNodeData>[] = graph.nodes.map((n) => {
  if (!isNodeLayer(n.layer)) throw new Error(`pipeline-graph.json: bad layer "${n.layer}" on ${n.id}`)
  if (!isNodeType(n.type)) throw new Error(`pipeline-graph.json: bad type "${n.type}" on ${n.id}`)
  const position = NODE_POSITIONS[n.id]
  if (!position) throw new Error(`pipeline-layout.ts: no position for node ${n.id} — regenerate NODE_POSITIONS`)
  const detail = NODE_DETAILS[n.id]
  if (!detail) throw new Error(`pipeline-details.ts: no details for node ${n.id}`)
  const planned = detail.status === 'planned' ? ' (planned)' : ''
  return {
    id: n.id,
    type: n.type,
    position,
    // The canvas is controlled and never reports measurements back, so the
    // MiniMap needs the (fixed, §4.2) node size up front to draw the nodes.
    initialWidth: NODE_WIDTH,
    initialHeight: NODE_HEIGHT,
    // Each node is a button for keyboard and screen reader users. The label says
    // "node" itself, so React Flow's role description is taken off.
    ariaRole: 'button',
    ariaLabel: `${n.label} node — ${LAYER_LABELS[n.layer]} layer`,
    domAttributes: { 'aria-pressed': false, 'aria-roledescription': undefined },
    data: {
      label: n.label,
      sublabel: n.sublabel,
      icon: n.icon,
      layer: n.layer,
      tooltip: `${n.label} · ${LAYER_LABELS[n.layer]}${planned}\n${detail.summary}`,
    },
  }
})

const NODE_LABELS = new Map(graph.nodes.map((n) => [n.id, n.label]))

export const PIPELINE_EDGES: Edge<FlowEdgeData>[] = graph.edges.map((e) => {
  const color = EDGE_COLORS[e.colorToken]
  if (!color) throw new Error(`pipeline-graph.json: bad colour token "${e.colorToken}" on ${e.source}→${e.target}`)
  const label = 'label' in e ? e.label : undefined
  // Optional handle ids: absent = the default Right → Left handles.
  const sourceHandle = 'sourceHandle' in e ? e.sourceHandle : undefined
  const targetHandle = 'targetHandle' in e ? e.targetHandle : undefined
  if (sourceHandle !== undefined && !isSourceHandle(sourceHandle)) {
    throw new Error(`pipeline-graph.json: bad sourceHandle "${sourceHandle}" on ${e.source}→${e.target}`)
  }
  if (targetHandle !== undefined && !isTargetHandle(targetHandle)) {
    throw new Error(`pipeline-graph.json: bad targetHandle "${targetHandle}" on ${e.source}→${e.target}`)
  }
  return {
    id: `${e.source}__${e.target}`,
    source: e.source,
    target: e.target,
    ...(sourceHandle ? { sourceHandle } : {}),
    ...(targetHandle ? { targetHandle } : {}),
    type: 'flowEdge',
    ariaLabel: `Connection from ${NODE_LABELS.get(e.source)} to ${NODE_LABELS.get(e.target)}${label ? `: ${label}` : ''}`,
    data: {
      color,
      colorToken: e.colorToken,
      sourceLabel: NODE_LABELS.get(e.source) ?? e.source,
      targetLabel: NODE_LABELS.get(e.target) ?? e.target,
      ...(label ? { label } : {}),
    },
  }
})

export const EDGE_TYPE_LABELS: Readonly<Record<string, string>> = {
  payload: 'Payload',
  queue: 'Queue',
  ddl: 'DDL',
  semantic: 'Semantic',
  storage: 'Storage',
  error: 'Error path',
  observability: 'Telemetry',
}
