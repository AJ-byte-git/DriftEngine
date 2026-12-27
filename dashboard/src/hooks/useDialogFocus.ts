import { useEffect, useRef } from 'react'
import type { FocusEvent, RefObject } from 'react'

interface DialogFocusOptions {
  open: boolean
  /** Changes each time the user opens the dialog; one that opens by itself takes no focus. */
  request: number
  /** Gets the focus on opening. */
  initialRef: RefObject<HTMLElement>
  /** Where focus returns when whatever opened the dialog is unknown or gone. */
  fallback: () => HTMLElement | null
}

interface DialogProps {
  ref: RefObject<HTMLDivElement>
  onFocus: () => void
  onBlur: (event: FocusEvent<HTMLDivElement>) => void
}

/**
 * Focus for a non-modal dialog: in when the user opens it, back when it closes. It is
 * not returned if the user has meanwhile moved on to something else on the page.
 * The dialog must become visible at once, or the focus cannot move into it.
 */
export function useDialogFocus({
  open,
  request,
  initialRef,
  fallback,
}: DialogFocusOptions): DialogProps {
  const dialogRef = useRef<HTMLDivElement>(null)
  const openerRef = useRef<HTMLElement | null>(null)
  const holdsFocus = useRef(false)
  const handledRequest = useRef(request)

  useEffect(() => {
    if (!open || request === handledRequest.current) return
    handledRequest.current = request
    const active = document.activeElement
    if (!dialogRef.current?.contains(active)) {
      openerRef.current = active instanceof HTMLElement && active !== document.body ? active : null
    }
    // The dialog is still off screen here: focusing must not scroll its container to it.
    initialRef.current?.focus({ preventScroll: true })
  }, [open, request, initialRef])

  useEffect(() => {
    if (open) return
    if (holdsFocus.current || dialogRef.current?.contains(document.activeElement)) {
      const opener = openerRef.current
      const target = opener?.isConnected ? opener : fallback()
      target?.focus({ preventScroll: true })
    }
    holdsFocus.current = false
    openerRef.current = null
  }, [open, fallback])

  return {
    ref: dialogRef,
    onFocus: () => {
      holdsFocus.current = true
    },
    // Focus lost to nowhere (a click on plain text, a hidden element) still counts as held.
    onBlur: (event) => {
      const next = event.relatedTarget
      if (next && !event.currentTarget.contains(next)) holdsFocus.current = false
    },
  }
}
