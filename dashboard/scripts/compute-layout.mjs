// Computes the Pipeline canvas node positions. Plain JavaScript, run with node.
//
//   cd dashboard && node scripts/compute-layout.mjs
//
// Input : src/data/pipeline-graph.json (the single shared node + edge list;
//         src/data/pipeline-layout.ts imports the same file).
// Output: a `NODE_POSITIONS` literal on stdout. Paste it into
//         src/data/pipeline-layout.ts, replacing the existing constant.
//
// dagre is a devDependency used ONLY by this script. It is never imported from
// src/ and must not appear in dist/.
//
// Layout (agent doc §3.3):
//   1. dagre, rankdir TB, ranksep 100, nodesep 60, 180×72 nodes, to get a
//      crossing-minimised x order.
//   2. Per-layer band adjustment: layers are stacked top-to-bottom
//      (ingestion → gateway → queue → graph → storage → observability), each in
//      its own horizontal band with at least BAND_GAP px between bands. Inside a
//      band, nodes keep their dagre x and are arranged into sub-rows by their
//      rank *within that layer*, so a layer is never taller than it needs to be.
//   3. Each band is centred on the widest band's centre line.

import { readFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import dagre from '@dagrejs/dagre'

const NODE_W = 180
const NODE_H = 72
const BAND_GAP = 140 // px between the bottom of one layer band and the top of the next
const ROW_GAP = 60 // px between sub-rows inside one band

const LAYER_ORDER = ['ingestion', 'gateway', 'queue', 'graph', 'storage', 'observability']

const dataPath = fileURLToPath(new URL('../src/data/pipeline-graph.json', import.meta.url))
const { nodes, edges } = JSON.parse(readFileSync(dataPath, 'utf8'))

// ── 1. dagre ────────────────────────────────────────────────────────────────
const g = new dagre.graphlib.Graph()
g.setGraph({ rankdir: 'TB', ranksep: 100, nodesep: 60, marginx: 40, marginy: 40 })
g.setDefaultEdgeLabel(() => ({}))
for (const n of nodes) g.setNode(n.id, { width: NODE_W, height: NODE_H })
for (const e of edges) g.setEdge(e.source, e.target)
dagre.layout(g)

// dagre reports centres; React Flow wants the top-left corner.
const raw = Object.fromEntries(
  nodes.map((n) => {
    const p = g.node(n.id)
    return [n.id, { x: p.x - NODE_W / 2, y: p.y - NODE_H / 2 }]
  }),
)

// ── 2. per-layer bands ──────────────────────────────────────────────────────
const byLayer = Object.fromEntries(LAYER_ORDER.map((l) => [l, nodes.filter((n) => n.layer === l)]))

const bands = LAYER_ORDER.map((layer) => {
  const members = byLayer[layer]
  // Sub-rows: distinct dagre y values inside this layer, in order.
  const ys = [...new Set(members.map((n) => Math.round(raw[n.id].y)))].sort((a, b) => a - b)
  const placed = members.map((n) => ({
    id: n.id,
    x: raw[n.id].x,
    row: ys.indexOf(Math.round(raw[n.id].y)),
  }))
  return { layer, placed, rows: ys.length }
})

// Nodes sharing a sub-row: catalogue-order x slots, and never overlapping.
for (const band of bands) {
  const rows = new Map()
  for (const p of band.placed) {
    if (!rows.has(p.row)) rows.set(p.row, [])
    rows.get(p.row).push(p)
  }
  for (const row of rows.values()) {
    // Same-rank siblings: keep dagre's x slots but hand them out in catalogue
    // order (Source A, B, C and Worker 1, 2, N read left → right).
    const slots = row.map((p) => p.x).sort((a, b) => a - b)
    const order = (p) => nodes.findIndex((n) => n.id === p.id)
    row.sort((a, b) => order(a) - order(b))
    row.forEach((p, i) => { p.x = slots[i] })
    for (let i = 1; i < row.length; i++) {
      const minX = row[i - 1].x + NODE_W + 40
      if (row[i].x < minX) row[i].x = minX
    }
  }
}

// ── 3. stack bands vertically, centre horizontally ──────────────────────────
const extent = (band) => {
  const xs = band.placed.map((p) => p.x)
  return { min: Math.min(...xs), max: Math.max(...xs) + NODE_W }
}
const widest = bands.reduce((a, b) => {
  const ea = extent(a)
  const eb = extent(b)
  return eb.max - eb.min > ea.max - ea.min ? b : a
})
const centre = (extent(widest).min + extent(widest).max) / 2

const positions = {}
let top = 0
const report = []
for (const band of bands) {
  const e = extent(band)
  const shift = centre - (e.min + e.max) / 2
  for (const p of band.placed) {
    positions[p.id] = {
      x: Math.round(p.x + shift),
      y: Math.round(top + p.row * (NODE_H + ROW_GAP)),
    }
  }
  const height = band.rows * NODE_H + (band.rows - 1) * ROW_GAP
  report.push(`${band.layer.padEnd(14)} y ${top}…${top + height}  (${band.rows} row${band.rows > 1 ? 's' : ''}, ${band.placed.length} nodes)`)
  top += height + BAND_GAP
}

// ── output ──────────────────────────────────────────────────────────────────
console.error(report.join('\n'))
console.log('export const NODE_POSITIONS: Record<string, { x: number; y: number }> = {')
for (const n of nodes) {
  const p = positions[n.id]
  console.log(`  '${n.id}': { x: ${p.x}, y: ${p.y} },`)
}
console.log('}')
