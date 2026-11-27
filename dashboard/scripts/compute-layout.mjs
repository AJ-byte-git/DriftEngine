// Computes the Pipeline canvas node positions. Plain JavaScript, run with node.
//
//   cd dashboard
//   node scripts/compute-layout.mjs            # print NODE_POSITIONS to stdout
//   node scripts/compute-layout.mjs --write    # also rewrite it in src/data/pipeline-layout.ts
//
// Input : src/data/pipeline-graph.json (the single shared node + edge list;
//         src/data/pipeline-layout.ts imports the same file).
// Output: a `NODE_POSITIONS` literal (stdout) and a layout report (stderr).
//
// dagre is a devDependency used ONLY by this script. It is never imported from
// src/ and must not appear in dist/.
//
// ── Layout (horizontal, decision 37) ────────────────────────────────────────
//
//   MAIN BAND  one left → right strip, dagre `rankdir: 'LR'`:
//       Sources → Source Router → Rate Limiter → Idempotency → Backpressure →
//       Redis Stream → Workers → conn-guard → inspector → semantic → ddl →
//       validation → execution → healing → memory
//     dagre decides the RANK (= x column) and the order of siblings inside a
//     rank (Source A/B/C, Worker 1/2/N are stacked vertically). The script then
//     re-spaces the columns itself (COLUMN GAPS below) and snaps every node to
//     a row (ROW PITCH below).
//
//     The 8 graph nodes follow GRAPH_ROW: the spine runs along row 0, the drift
//     branch (semantic → ddl → validation) is lifted one row up and `healing`
//     dropped one row down. That keeps every route clear of intermediate nodes:
//     NO_DRIFT (inspector → execution) runs straight along row 0 under the lifted
//     branch, and execution → memory runs straight past the dropped healing node.
//
//   LANE  Storage + Observability sit in ONE row below the main band, at least
//     LANE_GAP px under its lowest node, aligned under the nodes they connect to
//     (see placeLane). No extra columns to the right of the graph section.
//
// All spacing knobs are the constants directly below. Edit them, re-run, done.

import { readFileSync, writeFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import dagre from '@dagrejs/dagre'

// ── TUNABLE CONSTANTS ───────────────────────────────────────────────────────

/** Node size in px. Fixed by the node contract (agent doc §4.2). */
const NODE_W = 180
const NODE_H = 72

// COLUMN GAPS ---------------------------------------------------------------
/** Smallest horizontal gap between two neighbouring columns (px). */
const MIN_GAP = 56
/** A column gap grows to fit the longest edge label between the two columns, so
 *  a label never overlaps a node. Width of one 10 px label character (px;
 *  measured ≈ 4.7–5.3 px in the browser, rounded up)… */
const LABEL_CHAR_W = 5.2
/** …plus padding around the label (px). */
const LABEL_PAD = 20
/** Extra gap (px) after a node's column, keyed by node id. Used where the label
 *  of a bypass edge (drawn above/below the row, centred over a column) would
 *  otherwise sit on top of a neighbouring label: here inspector → semantic
 *  ("NEW_NESTED / TYPE_CONFLICT") and inspector → ddl ("NEW_SCALAR / TYPE_WIDENING"). */
const EXTRA_GAP_AFTER = { semantic: 56 }

// ROW PITCH -----------------------------------------------------------------
/** Vertical distance between two row centres. NODE_H + 60 px of air. */
const ROW_PITCH = NODE_H + 60

/** Rows (in ROW_PITCH units, 0 = spine, negative = up) of the 8 graph nodes. */
const GRAPH_ROW = {
  'conn-guard': 0,
  inspector: 0,
  semantic: -1,
  ddl: -1,
  validation: -1,
  execution: 0,
  healing: 1,
  memory: 0,
}

// LANE (Storage + Observability) ---------------------------------------------
/** Free space between the lowest main-band node and the lane (px). Must be >= 120. */
const LANE_GAP = 140
/** Horizontal gap between two neighbouring nodes inside the lane (px). */
const LANE_NODE_GAP = 90
/** The observability row (otel → prometheus → grafana) starts under this node. */
const OBS_ANCHOR = 'semantic'
/** redis-store sits under the middle of these two (gateway ↔ queue boundary). */
const REDIS_STORE_BETWEEN = ['backpressure', 'redis-stream']

// Layers laid out by dagre in the main band; the rest go to the lane.
const MAIN_LAYERS = ['ingestion', 'gateway', 'queue', 'graph']

// ── load ────────────────────────────────────────────────────────────────────

const dataPath = fileURLToPath(new URL('../src/data/pipeline-graph.json', import.meta.url))
const layoutPath = fileURLToPath(new URL('../src/data/pipeline-layout.ts', import.meta.url))
const { nodes, edges } = JSON.parse(readFileSync(dataPath, 'utf8'))

const mainNodes = nodes.filter((n) => MAIN_LAYERS.includes(n.layer))
const mainIds = new Set(mainNodes.map((n) => n.id))
const catalogueIndex = (id) => nodes.findIndex((n) => n.id === id)

// ── 1. dagre LR: ranks and sibling order ────────────────────────────────────
// Only main-band edges, minus the backward re-queue edge (conn-guard →
// redis-stream), which would otherwise create a cycle.
const isBackEdge = (e) => e.source === 'conn-guard' && e.target === 'redis-stream'
const mainEdges = edges.filter((e) => mainIds.has(e.source) && mainIds.has(e.target) && !isBackEdge(e))

const g = new dagre.graphlib.Graph()
g.setGraph({ rankdir: 'LR', ranksep: 80, nodesep: 40, marginx: 0, marginy: 0 })
g.setDefaultEdgeLabel(() => ({}))
for (const n of mainNodes) g.setNode(n.id, { width: NODE_W, height: NODE_H })
for (const e of mainEdges) g.setEdge(e.source, e.target)
dagre.layout(g)

// dagre centres → rank index (distinct x, ascending) and in-rank order (by y).
const dagreX = (id) => g.node(id).x
const dagreY = (id) => g.node(id).y
const rankXs = [...new Set(mainNodes.map((n) => Math.round(dagreX(n.id))))].sort((a, b) => a - b)
const rankOf = Object.fromEntries(mainNodes.map((n) => [n.id, rankXs.indexOf(Math.round(dagreX(n.id)))]))

// ── 2. column x positions: gap = max(MIN_GAP, widest label between the columns)
const labelWidth = (label) => label.length * LABEL_CHAR_W + LABEL_PAD
const gapAfterRank = rankXs.map((_, r) => {
  const labels = mainEdges
    .filter((e) => rankOf[e.source] === r && rankOf[e.target] === r + 1 && e.label)
    .map((e) => labelWidth(e.label))
  const extra = mainNodes
    .filter((n) => rankOf[n.id] === r)
    .reduce((sum, n) => Math.max(sum, EXTRA_GAP_AFTER[n.id] ?? 0), 0)
  return Math.max(MIN_GAP, ...labels) + extra
})
const columnX = [0]
for (let r = 1; r < rankXs.length; r++) columnX[r] = columnX[r - 1] + NODE_W + gapAfterRank[r - 1]

// ── 3. rows ─────────────────────────────────────────────────────────────────
// Graph layer: explicit GRAPH_ROW. Every other layer: siblings of one rank are
// stacked and centred on the spine (row 0), in dagre's order (catalogue order on ties).
const rowOf = {}
const byRank = new Map()
for (const n of mainNodes) {
  if (n.layer === 'graph') {
    if (!(n.id in GRAPH_ROW)) throw new Error(`GRAPH_ROW has no entry for ${n.id}`)
    rowOf[n.id] = GRAPH_ROW[n.id]
    continue
  }
  const r = rankOf[n.id]
  if (!byRank.has(r)) byRank.set(r, [])
  byRank.get(r).push(n.id)
}
for (const ids of byRank.values()) {
  ids.sort((a, b) => dagreY(a) - dagreY(b) || catalogueIndex(a) - catalogueIndex(b))
  ids.forEach((id, i) => { rowOf[id] = i - (ids.length - 1) / 2 })
}

const positions = {} // top-left corners, spine row centre at y = 0 for now
for (const n of mainNodes) {
  positions[n.id] = { x: columnX[rankOf[n.id]], y: rowOf[n.id] * ROW_PITCH - NODE_H / 2 }
}

// ── 4. lane: Storage + Observability, one row below the main band ───────────
const mainBottom = Math.max(...mainNodes.map((n) => positions[n.id].y + NODE_H))
const laneY = mainBottom + LANE_GAP
const centreX = (id) => positions[id].x + NODE_W / 2
const place = (id, centre) => { positions[id] = { x: centre - NODE_W / 2, y: laneY } }
const laneStep = NODE_W + LANE_NODE_GAP

// Storage: pg-primary under execution/memory (their midpoint), read-pool next to
// it, under memory (so nothing sticks out to the right of the graph section).
place('pg-primary', (centreX('execution') + centreX('memory')) / 2)
place('read-pool', centreX('memory'))
// redis-store: gateway ↔ queue boundary.
place('redis-store', (centreX(REDIS_STORE_BETWEEN[0]) + centreX(REDIS_STORE_BETWEEN[1])) / 2)
// Observability: a row, left → right, starting under OBS_ANCHOR.
place('otel', centreX(OBS_ANCHOR))
place('prometheus', centreX('otel') + laneStep)
place('grafana', centreX('prometheus') + laneStep)

// Lane nodes must not overlap each other.
const laneIds = nodes.filter((n) => !MAIN_LAYERS.includes(n.layer)).map((n) => n.id)
const laneSorted = [...laneIds].sort((a, b) => positions[a].x - positions[b].x)
for (let i = 1; i < laneSorted.length; i++) {
  const prev = positions[laneSorted[i - 1]]
  const cur = positions[laneSorted[i]]
  if (cur.x < prev.x + NODE_W + 40) {
    throw new Error(`lane overlap: ${laneSorted[i - 1]} / ${laneSorted[i]} — adjust OBS_ANCHOR / REDIS_STORE_BETWEEN / LANE_NODE_GAP`)
  }
}

// ── 5. normalise to a (0, 0) origin, round ──────────────────────────────────
const minX = Math.min(...Object.values(positions).map((p) => p.x))
const minY = Math.min(...Object.values(positions).map((p) => p.y))
for (const id of Object.keys(positions)) {
  positions[id] = { x: Math.round(positions[id].x - minX), y: Math.round(positions[id].y - minY) }
}

// ── report ──────────────────────────────────────────────────────────────────
const maxX = Math.max(...Object.values(positions).map((p) => p.x)) + NODE_W
const maxY = Math.max(...Object.values(positions).map((p) => p.y)) + NODE_H
const mainBandBottom = Math.max(...mainNodes.map((n) => positions[n.id].y)) + NODE_H
const laneTop = positions['pg-primary'].y
const VIEW_W = 1920 - 240 // 1920 px screen minus the 240 px sidebar
const VIEW_H = 1080
const fitZoom = (pad) => Math.min(VIEW_W / (maxX * (1 + 2 * pad)), VIEW_H / (maxY * (1 + 2 * pad)))
console.error(
  [
    `ranks ${rankXs.length}, column gaps ${gapAfterRank.slice(0, -1).join(' ')}`,
    `main band y 0…${mainBandBottom}, lane y ${laneTop}…${laneTop + NODE_H} (gap ${laneTop - mainBandBottom} px)`,
    `canvas ${maxX} × ${maxY} px`,
    `fitView zoom on ${VIEW_W}×${VIEW_H}: ${fitZoom(0.1).toFixed(3)} (padding 0.1), ${fitZoom(0.03).toFixed(3)} (padding 0.03)`,
  ].join('\n'),
)

// ── output ──────────────────────────────────────────────────────────────────
const literal = [
  'export const NODE_POSITIONS: Record<string, { x: number; y: number }> = {',
  ...nodes.map((n) => `  '${n.id}': { x: ${positions[n.id].x}, y: ${positions[n.id].y} },`),
  '}',
].join('\n')
console.log(literal)

if (process.argv.includes('--write')) {
  const src = readFileSync(layoutPath, 'utf8')
  const re = /export const NODE_POSITIONS: Record<string, \{ x: number; y: number \}> = \{[\s\S]*?\n\}/
  if (!re.test(src)) throw new Error('NODE_POSITIONS literal not found in pipeline-layout.ts')
  writeFileSync(layoutPath, src.replace(re, literal))
  console.error('rewrote NODE_POSITIONS in src/data/pipeline-layout.ts')
}
