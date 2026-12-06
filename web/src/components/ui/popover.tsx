import * as React from "react"
import * as PopoverPrimitive from "@radix-ui/react-popover"

import { cn } from "@/lib/utils"
import { closeAutoFocus } from "@/lib/inputModality"
import { useOverlayRef } from "@/lib/overlayLayer"

const Popover = PopoverPrimitive.Root

const PopoverTrigger = PopoverPrimitive.Trigger

const PopoverAnchor = PopoverPrimitive.Anchor

const PopoverClose = PopoverPrimitive.Close

function PopoverContent({
  ref,
  className,
  align = "center",
  sideOffset = 4,
  onCloseAutoFocus,
  ...props
}: React.ComponentProps<typeof PopoverPrimitive.Content>) {
  const overlay = useOverlayRef(ref)
  return (
    <PopoverPrimitive.Portal forceMount={props.forceMount}>
      <PopoverPrimitive.Content
        ref={overlay}
        data-slot="popover"
        align={align}
        sideOffset={sideOffset}
        onCloseAutoFocus={closeAutoFocus(onCloseAutoFocus)}
        className={cn(
          "z-1030 w-72 rounded-md border bg-popover p-4 text-popover-foreground shadow-md outline-hidden pop-in",
          className
        )}
        {...props}
      />
    </PopoverPrimitive.Portal>
  )
}

export { Popover, PopoverTrigger, PopoverContent, PopoverAnchor, PopoverClose }
