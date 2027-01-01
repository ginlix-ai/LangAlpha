import { cn } from "../../lib/utils"

export type ButtonVariant = "default" | "destructive" | "outline" | "secondary" | "ghost" | "link"
export type ButtonSize = "default" | "sm" | "lg" | "icon" | "compact" | "xs" | "icon-compact" | "icon-xs"
export type ButtonTone = "danger"

// Accent discipline (DESIGN.md): the amber is annotation-only — never a
// button fill, hover wash, or focus ring. Primary is the neutral
// near-white/near-charcoal pair; hovers are the neutral tint.
const variants: Record<ButtonVariant, string> = {
  default:
    "bg-(--color-btn-primary-bg) text-(--color-btn-primary-text) hover:opacity-90",
  destructive: "bg-destructive text-destructive-foreground hover:bg-destructive/90",
  outline: "border border-input bg-background hover:bg-(--color-bg-hover)",
  secondary: "bg-secondary text-secondary-foreground hover:bg-secondary/80",
  ghost: "hover:bg-(--color-bg-hover)",
  link: "underline-offset-4 hover:underline",
}

// One height for the controls of one row, so pick the row's size and give it to
// each of them (DESIGN.md § Buttons); lint refuses a height written on a Button.
// The two smallest stand beside a heading or in a row of a list, and take a
// finger's hit area on a touch screen.
const sizes: Record<ButtonSize, string> = {
  default: "h-10 px-4 py-2",
  sm: "h-9 rounded-md px-3",
  lg: "h-11 rounded-md px-8",
  icon: "h-10 w-10",
  compact: "tap-target h-8 gap-1.5 px-3",
  xs: "tap-target h-7 gap-1.5 px-2.5 text-xs",
  "icon-compact": "tap-target size-8 shrink-0",
  "icon-xs": "tap-target size-7 shrink-0",
}

/** A button's look, for an element that has to be a link but reads as a button. */
export function buttonClass({
  variant = "default",
  size = "default",
  className,
}: { variant?: ButtonVariant; size?: ButtonSize; className?: string } = {}) {
  return cn(
    // Every variant but a link is a committing control, so it presses in
    // (`press`, styles/animations.css); a link only underlines.
    "inline-flex items-center justify-center rounded-md text-sm font-medium disabled:pointer-events-none disabled:opacity-50",
    variant === "link" ? "transition-colors" : "press",
    variants[variant],
    sizes[size],
    className
  )
}

/**
 * The hooks the card styles draw a button by (styles/cardStyle.css), for an
 * element that keeps its own classes but should look like the buttons beside
 * it: Terminal's bracketed words, Soft's pills, a destructive one's box.
 */
export function buttonSlot(variant: ButtonVariant = "default", tone?: ButtonTone) {
  return { "data-slot": "button", "data-variant": variant, "data-tone": tone } as const
}

/**
 * A door: a button that leads somewhere, its own arrow or chevron giving way
 * to Terminal's brackets. With a variant it takes that button's shape too;
 * without one it is words alone.
 */
export function doorSlot(variant?: ButtonVariant) {
  return { "data-slot": "door", "data-variant": variant } as const
}
