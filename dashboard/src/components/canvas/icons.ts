/// <reference types="vite/client" />
import {
  Activity,
  AlignLeft,
  BarChart2,
  BookOpen,
  Braces,
  Cpu,
  Database,
  FileJson,
  Fingerprint,
  Gauge,
  GitBranch,
  GitFork,
  HardDrive,
  HeartPulse,
  Layers,
  LineChart,
  MemoryStick,
  Radio,
  ScanLine,
  Search,
  Shield,
  ShieldCheck,
  Telescope,
  Zap,
  Workflow,
} from 'lucide-react'
import type { LucideIcon } from 'lucide-react'

/**
 * Icons addressable by `CanvasNodeData.icon`. An explicit registry (rather than
 * `import * as LucideIcons`) keeps lucide-react tree-shakeable: a namespace
 * import would pull every icon in the library into the bundle.
 *
 * To use a new icon on the canvas, import it here and add it to the map.
 */
const CANVAS_ICONS: Readonly<Record<string, LucideIcon>> = {
  Activity,
  AlignLeft,
  BarChart2,
  BookOpen,
  Braces,
  Cpu,
  Database,
  FileJson,
  Fingerprint,
  Gauge,
  GitBranch,
  GitFork,
  HardDrive,
  HeartPulse,
  Layers,
  LineChart,
  MemoryStick,
  Radio,
  ScanLine,
  Search,
  Shield,
  ShieldCheck,
  Telescope,
  Zap,
}

const FALLBACK_ICON: LucideIcon = Workflow

/** Resolve an icon by name. Never returns undefined; unknown names fall back. */
export function resolveCanvasIcon(name: string): LucideIcon {
  const icon = CANVAS_ICONS[name]
  if (icon) return icon
  if (import.meta.env.DEV) {
    console.warn(`[canvas] unknown icon "${name}" — using the fallback icon`)
  }
  return FALLBACK_ICON
}
