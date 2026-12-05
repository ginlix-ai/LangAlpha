import { cn } from "@/lib/utils";

/**
 * The mark of an agent at work with nothing else on screen to show for it: one
 * dot in the accent that fades down and back in place. It does not travel: it
 * takes turns with a status line whose glyph turns and with text typing out,
 * and a second thing in motion beside either was the busiest part of a turn.
 */
export default function BreathingDot({ className }: { className?: string }) {
  return <div aria-hidden="true" className={cn("breathing-dot text-(--color-accent-primary)", className)} />;
}
