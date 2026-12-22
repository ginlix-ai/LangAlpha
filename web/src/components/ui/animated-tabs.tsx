"use client";

import { useEffect, useRef } from "react";
import { motion } from "@/lib/framer";
import { SPRING_INDICATOR } from "@/lib/motion";
import { useStyleLength } from "@/lib/cardStyle";
import { cn } from "@/lib/utils";

interface Tab {
  id: string;
  label: string;
}

interface AnimatedTabsProps {
  tabs: Tab[];
  value: string;
  onChange: (tabId: string) => void;
  layoutId?: string;
  /** `underline` is for a page's own sections: words over a hairline, which
   *  leave the boxed look to the filters beneath them. */
  variant?: "pill" | "underline";
}

export function AnimatedTabs({
  tabs,
  value,
  onChange,
  layoutId = "bubble",
  variant = "pill",
}: AnimatedTabsProps) {
  // Only animate the indicator when the selected tab actually changed,
  // not when a parent re-render shifts this component's Y position.
  const prevValue = useRef(value);
  const valueChanged = prevValue.current !== value;
  useEffect(() => { prevValue.current = value; });
  const underline = variant === "underline";
  // A number, not a var(): framer corrects a px radius while the indicator
  // slides and leaves a string it cannot parse uncorrected. Soft draws
  // it as a pill, as its other choices are; Terminal hides it
  // (styles/cardStyle.css).
  const indicatorRadius = useStyleLength("--cs-radius-pill", 6);

  return (
    <div data-slot="tabs" data-variant={variant} className={underline ? "flex gap-5" : "flex space-x-1"}>
      {tabs.map((tab) => {
        const isActive = value === tab.id;
        return (
          <button
            key={tab.id}
            type="button"
            data-slot="tab"
            data-active={isActive || undefined}
            aria-pressed={isActive}
            onClick={() => onChange(tab.id)}
            className={cn(
              "relative cursor-pointer text-sm font-medium outline-hidden transition-colors focus-visible:ring-2 focus-visible:ring-ring",
              underline ? "whitespace-nowrap pt-1 pb-2.5 focus-visible:ring-inset pointer-coarse:min-h-11" : "rounded-md px-3 py-1.5",
              !isActive && "hover:opacity-60",
            )}
            style={{
              color: isActive
                ? 'var(--color-text-primary)'
                : 'var(--color-text-secondary)',
              WebkitTapHighlightColor: "transparent",
            }}
          >
            {isActive && (
              <motion.span
                layoutId={layoutId}
                data-slot="tab-indicator"
                className={underline ? "absolute inset-x-0 bottom-0 h-0.5" : "absolute inset-0"}
                style={underline ? { backgroundColor: 'var(--color-text-primary)' } : {
                  borderRadius: indicatorRadius,
                  backgroundColor: 'var(--color-shell-fill, var(--color-bg-elevated))',
                  // The elevated fill alone is nearly invisible on a white page,
                  // so a hairline edge keeps the pill legible on both themes.
                  // The open styles leave it unfilled and edged in ink.
                  boxShadow: 'inset 0 0 0 1px var(--color-shell-ink, var(--color-border-default))',
                }}
                transition={valueChanged ? SPRING_INDICATOR : { duration: 0 }}
              />
            )}
            <span className="relative z-10">{tab.label}</span>
          </button>
        );
      })}
    </div>
  );
}
