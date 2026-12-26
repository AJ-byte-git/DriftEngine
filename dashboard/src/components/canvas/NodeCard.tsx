import { Handle, Position } from '@xyflow/react'
import type { JSX } from 'react'
import type { CanvasNodeData, NodeVisualState } from '../../types'
import { resolveCanvasIcon } from './icons'

interface StateStyle {
  bg: string
  border: string
  label: string
  sublabel: string
}

// Colours come from the --c-* tokens (index.css). Hard borders, no shadow or glow.
const STATE_STYLES: Record<NodeVisualState, StateStyle> = {
  idle: {
    bg: 'bg-[var(--c-bg-node-idle)]',
    border: 'border border-[var(--c-border-node)]',
    label: 'text-[var(--c-text-primary)]',
    sublabel: 'text-[var(--c-text-secondary)]',
  },
  active: {
    bg: 'bg-[var(--c-bg-node-active)]',
    border: 'border-2 border-[var(--c-border-node-active)]',
    label: 'text-[var(--c-text-primary)]',
    sublabel: 'text-[var(--c-text-primary)]',
  },
  visited: {
    bg: 'bg-[var(--c-bg-node-visited)]',
    border: 'border border-[color:color-mix(in_srgb,var(--c-border-node)_50%,transparent)]',
    label: 'text-[var(--c-text-disabled)]',
    sublabel: 'text-[var(--c-text-disabled)]',
  },
  error: {
    bg: 'bg-[var(--c-bg-node-error)]',
    border: 'border-2 border-[var(--c-border-node-error)]',
    label: 'text-red-300',
    sublabel: 'text-red-300',
  },
  success: {
    bg: 'bg-[color:color-mix(in_srgb,var(--c-success)_18%,var(--c-bg-node-idle))]',
    border: 'border-2 border-[var(--c-success)]',
    label: 'text-[var(--c-text-primary)]',
    sublabel: 'text-green-300',
  },
  warning: {
    bg: 'bg-[color:color-mix(in_srgb,var(--c-warning)_18%,var(--c-bg-node-idle))]',
    border: 'border-2 border-[var(--c-warning)]',
    label: 'text-[var(--c-text-primary)]',
    sublabel: 'text-amber-300',
  },
}

// Selection replaces only the border, so the state's background stays readable.
const SELECTED_BORDER = 'border-2 border-[var(--c-selection)]'

// Edges are the only visible connection: the handles are 1 px, fully transparent.
const HANDLE_STYLE = {
  width: 1,
  height: 1,
  minWidth: 0,
  minHeight: 0,
  background: 'transparent',
  border: 'none',
  opacity: 0,
  pointerEvents: 'none',
} as const

/**
 * Shared body of the four canvas node types (agent doc §4.2): 180 × 72, 10 px
 * radius, 20 px icon, 14 px label, 11 px sublabel.
 *
 * Handle convention (all invisible, none connectable): the DEFAULT target is on
 * the Left and the DEFAULT source on the Right (no id), so the main flow reads
 * left → right. Edges that leave or enter from above or below use the extra
 * handles `t-top`, `t-bottom`, `s-top`, `s-bottom` (see `TargetHandleId` /
 * `SourceHandleId`). The default handles are rendered first: an edge without a
 * handle id resolves to the first handle of its type.
 */
export default function NodeCard({ data }: { data: CanvasNodeData }): JSX.Element {
  const Icon = resolveCanvasIcon(data.icon)
  const style = STATE_STYLES[data.visualState ?? 'idle']

  return (
    <div
      title={data.tooltip}
      className={`relative box-border flex h-[72px] w-[180px] items-center gap-3 rounded-[10px] px-3 ${style.bg} ${
        data.selected ? SELECTED_BORDER : style.border
      }`}
    >
      <Handle type="target" position={Position.Left} isConnectable={false} style={HANDLE_STYLE} />
      <Handle type="source" position={Position.Right} isConnectable={false} style={HANDLE_STYLE} />
      <Handle id="t-top" type="target" position={Position.Top} isConnectable={false} style={HANDLE_STYLE} />
      <Handle id="t-bottom" type="target" position={Position.Bottom} isConnectable={false} style={HANDLE_STYLE} />
      <Handle id="s-top" type="source" position={Position.Top} isConnectable={false} style={HANDLE_STYLE} />
      <Handle id="s-bottom" type="source" position={Position.Bottom} isConnectable={false} style={HANDLE_STYLE} />
      <Icon size={20} className={`shrink-0 ${style.sublabel}`} aria-hidden="true" />
      <div className="min-w-0">
        <div className={`truncate text-[14px] font-semibold leading-tight ${style.label}`}>
          {data.label}
        </div>
        <div className={`mt-0.5 truncate text-[11px] leading-tight ${style.sublabel}`}>
          {data.sublabel}
        </div>
      </div>
      {data.badge ? (
        <span className="absolute -right-2 -top-2.5 rounded-full border border-[var(--c-edge-error)] bg-[var(--c-bg-node-error)] px-1.5 text-[11px] font-semibold leading-[18px] text-red-300">
          {data.badge}
        </span>
      ) : null}
    </div>
  )
}
