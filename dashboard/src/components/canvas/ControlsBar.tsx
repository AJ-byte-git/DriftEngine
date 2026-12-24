import { useReactFlow } from '@xyflow/react'
import { Maximize2, Minus, Pause, Play, Plus, RotateCcw, StepForward } from 'lucide-react'
import type { JSX } from 'react'
import type { PlaybackStatus } from '../../types'

interface ControlsBarProps {
  playbackStatus: PlaybackStatus
  currentStep: number
}

const BUTTON =
  'flex h-9 min-w-9 items-center justify-center gap-2 rounded-md border border-[var(--c-border)] bg-[var(--c-bg-elevated)] px-2 text-sm text-[var(--c-text-primary)] enabled:hover:bg-[var(--c-bg-node-active)] disabled:cursor-not-allowed disabled:opacity-40'

/**
 * Bar under the canvas. Playback buttons are inert until Phase 4; the view
 * buttons drive React Flow, so this must sit inside a <ReactFlowProvider>.
 */
export default function ControlsBar({ playbackStatus, currentStep }: ControlsBarProps): JSX.Element {
  const { fitView, zoomIn, zoomOut } = useReactFlow()
  const playing = playbackStatus === 'playing'
  const PlayPauseIcon = playing ? Pause : Play
  const playPauseLabel = playing ? 'Pause' : 'Play'

  return (
    <div className="flex h-14 shrink-0 items-center justify-between gap-4 border-t border-[var(--c-border)] bg-[var(--c-bg-surface)] px-4">
      <div className="flex gap-2">
        <button type="button" className={BUTTON} disabled aria-label="Reset" title="Reset">
          <RotateCcw size={16} />
        </button>
        <button type="button" className={BUTTON} disabled aria-label={playPauseLabel} title={playPauseLabel}>
          <PlayPauseIcon size={16} />
        </button>
        <button type="button" className={BUTTON} disabled aria-label="Step" title="Step">
          <StepForward size={16} />
        </button>
      </div>

      {/* Static until Phase 4 loads a scenario's steps. */}
      <div className="truncate text-sm text-[var(--c-text-secondary)]">
        Step {currentStep} of 0
      </div>

      <div className="flex gap-2">
        <button type="button" className={BUTTON} onClick={() => void fitView({ padding: 0.02 })}>
          <Maximize2 size={16} />
          Fit all
        </button>
        <button type="button" className={BUTTON} onClick={() => void zoomIn()} aria-label="Zoom in" title="Zoom in">
          <Plus size={16} />
        </button>
        <button type="button" className={BUTTON} onClick={() => void zoomOut()} aria-label="Zoom out" title="Zoom out">
          <Minus size={16} />
        </button>
      </div>
    </div>
  )
}
