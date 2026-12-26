import { useReactFlow } from '@xyflow/react'
import { Maximize2, Minus, Pause, Play, Plus, RotateCcw, StepForward } from 'lucide-react'
import type { JSX } from 'react'
import type { PlaybackStatus } from '../../types'

interface ControlsBarProps {
  playbackStatus: PlaybackStatus
  currentStep: number // -1 before the first step
  lastStep: number
  stepLabel: string | null
  speedMs: number
  /** Set while a job is tracked: replaces the step text and disables the playback. */
  trackingText: string | null
  onPlay: () => void
  onPause: () => void
  onStep: () => void
  onReset: () => void
  onSpeedChange: (speedMs: number) => void
}

const BUTTON =
  'flex h-9 min-w-9 items-center justify-center gap-2 rounded-md border border-[var(--c-border)] bg-[var(--c-bg-elevated)] px-2 text-sm text-[var(--c-text-primary)] enabled:hover:bg-[var(--c-bg-node-active)] disabled:cursor-not-allowed disabled:opacity-40'

/**
 * Bar under the canvas: simulation playback, the current step, and the view
 * buttons. The latter drive React Flow, so this must sit inside a
 * <ReactFlowProvider>.
 */
export default function ControlsBar({
  playbackStatus,
  currentStep,
  lastStep,
  stepLabel,
  speedMs,
  trackingText,
  onPlay,
  onPause,
  onStep,
  onReset,
  onSpeedChange,
}: ControlsBarProps): JSX.Element {
  const { fitView, zoomIn, zoomOut } = useReactFlow()
  const tracking = trackingText !== null
  const playing = playbackStatus === 'playing'
  const complete = playbackStatus === 'complete'
  const PlayPauseIcon = playing ? Pause : Play
  const playPauseLabel = playing ? 'Pause' : 'Play'

  return (
    <div className="flex h-14 shrink-0 items-center justify-between gap-4 border-t border-[var(--c-border)] bg-[var(--c-bg-surface)] px-4">
      <div className="flex items-center gap-2">
        <button
          type="button"
          className={BUTTON}
          onClick={onReset}
          disabled={tracking || playbackStatus === 'idle'}
          aria-label="Reset"
          title="Reset"
        >
          <RotateCcw size={16} />
        </button>
        <button
          type="button"
          className={BUTTON}
          onClick={playing ? onPause : onPlay}
          disabled={tracking}
          aria-label={playPauseLabel}
          title={playPauseLabel}
        >
          <PlayPauseIcon size={16} />
        </button>
        <button
          type="button"
          className={BUTTON}
          onClick={onStep}
          disabled={tracking || playing || complete}
          aria-label="Step"
          title="Step"
        >
          <StepForward size={16} />
        </button>
        <label className="ml-2 flex items-center gap-2 whitespace-nowrap text-xs text-[var(--c-text-secondary)]">
          <input
            type="range"
            min={500}
            max={4000}
            step={100}
            value={speedMs}
            disabled={tracking}
            onChange={(event) => onSpeedChange(Number(event.target.value))}
            aria-label="Time per step"
            className="w-28 accent-[var(--c-accent-hover)] disabled:cursor-not-allowed disabled:opacity-40"
          />
          <span className="w-14 tabular-nums">{(speedMs / 1000).toFixed(1)} s/step</span>
        </label>
      </div>

      <div
        role={tracking ? 'status' : undefined}
        className="min-w-0 truncate text-sm text-[var(--c-text-secondary)]"
      >
        {tracking ? (
          trackingText
        ) : stepLabel === null ? (
          'Ready'
        ) : (
          <>
            Step {currentStep} of {lastStep} · {stepLabel}
            {complete ? ' · Complete' : ''}
          </>
        )}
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
