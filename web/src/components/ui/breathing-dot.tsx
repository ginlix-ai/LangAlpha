import { cn } from "@/lib/utils";

/**
 * The mark of an agent at work with nothing else on screen to show for it: one
 * dot that fades down and back in place. It does not travel, because it sits
 * under a status line whose own glyph turns, and a second thing in motion
 * there was the busiest part of a turn. Drawn in `currentColor`.
 */
export default function BreathingDot({ className }: { className?: string }) {
  return <div aria-hidden="true" className={cn("breathing-dot", className)} />;
}
