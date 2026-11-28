import { useCallback, type ReactNode } from "react"
import { createPortal } from "react-dom"

import { boxesOf, holdOverlay, useModalOverlay } from "@/lib/overlayLayer"

/** A modal's count, for content that mounts only while open, as Radix's does. */
export function ModalOverlay(): null {
  useModalOverlay()
  return null
}

/**
 * `createPortal` to the body for an overlay the app draws itself, counted on
 * the overlay layer. Its box draws nothing of its own (`display: contents`), so
 * the overlay is measured by what it renders, and one that renders nothing, a
 * drag overlay at rest, counts nowhere. `everywhere` for a modal.
 */
export function OverlayPortal({ children, everywhere = false }: { children: ReactNode; everywhere?: boolean }) {
  const ref = useCallback((node: HTMLDivElement | null) => {
    if (!node) return undefined
    return holdOverlay(everywhere ? null : () => boxesOf(node.children))
  }, [everywhere])
  return createPortal(<div ref={ref} style={{ display: "contents" }}>{children}</div>, document.body)
}
