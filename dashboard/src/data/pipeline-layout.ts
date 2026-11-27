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
//   node scripts/compute-layout.mjs      # prints the new NODE_POSITIONS literal
//
// then paste the printed literal over the constant below. Never import dagre
// from src/.

import type { Edge, Node } from '@xyflow/react'
import type { CanvasNodeData, FlowEdgeData, NodeLayer } from '../types'
import graph from './pipeline-graph.json'

export const NODE_POSITIONS: Record<string, { x: number; y: number }> = {
  'src-a': { x: 503, y: 0 },
  'src-b': { x: 743, y: 0 },
  'src-c': { x: 983, y: 0 },
  'source-router': { x: 788, y: 132 },
  'rate-limiter': { x: 710, y: 344 },
  'idempotency': { x: 775, y: 476 },
  'backpressure': { x: 775, y: 608 },
  'redis-stream': { x: 690, y: 820 },
  'worker-1': { x: 450, y: 952 },
  'worker-2': { x: 795, y: 952 },
  'worker-n': { x: 1035, y: 952 },
  'conn-guard': { x: 933, y: 1164 },
  'inspector': { x: 698, y: 1296 },
  'semantic': { x: 813, y: 1428 },
  'ddl': { x: 943, y: 1560 },
  'validation': { x: 683, y: 1692 },
  'execution': { x: 543, y: 1824 },
  'healing': { x: 813, y: 1956 },
  'memory': { x: 728, y: 2088 },
  'pg-primary': { x: 683, y: 2432 },
  'read-pool': { x: 683, y: 2564 },
  'redis-store': { x: 803, y: 2300 },
  'otel': { x: 743, y: 2776 },
  'prometheus': { x: 743, y: 2908 },
  'grafana': { x: 743, y: 3040 },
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

export const PIPELINE_NODES: Node<CanvasNodeData>[] = graph.nodes.map((n) => {
  if (!isNodeLayer(n.layer)) throw new Error(`pipeline-graph.json: bad layer "${n.layer}" on ${n.id}`)
  if (!isNodeType(n.type)) throw new Error(`pipeline-graph.json: bad type "${n.type}" on ${n.id}`)
  const position = NODE_POSITIONS[n.id]
  if (!position) throw new Error(`pipeline-layout.ts: no position for node ${n.id} — regenerate NODE_POSITIONS`)
  return {
    id: n.id,
    type: n.type,
    position,
    data: {
      label: n.label,
      sublabel: n.sublabel,
      icon: n.icon,
      layer: n.layer,
    },
  }
})

export const PIPELINE_EDGES: Edge<FlowEdgeData>[] = graph.edges.map((e) => {
  const color = EDGE_COLORS[e.colorToken]
  if (!color) throw new Error(`pipeline-graph.json: bad colour token "${e.colorToken}" on ${e.source}→${e.target}`)
  const label = 'label' in e ? e.label : undefined
  return {
    id: `${e.source}__${e.target}`,
    source: e.source,
    target: e.target,
    type: 'flowEdge',
    data: { color, colorToken: e.colorToken, ...(label ? { label } : {}) },
  }
})
