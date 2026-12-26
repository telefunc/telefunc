export { TooltipProvider, Tooltip }

import { Tooltip as TooltipPrimitive } from '@base-ui/react/tooltip'
import type { ReactElement, ReactNode } from 'react'

const TooltipProvider = TooltipPrimitive.Provider

/** Explains `children`, a single button, when someone points at it. */
function Tooltip({ text, children }: { text: ReactNode; children: ReactElement }) {
  return (
    <TooltipPrimitive.Root>
      <TooltipPrimitive.Trigger render={children} />
      <TooltipPrimitive.Portal>
        <TooltipPrimitive.Positioner sideOffset={6} collisionPadding={8} side="bottom" className="isolate z-50">
          <TooltipPrimitive.Popup
            className={
              'flex items-center gap-2 rounded-md bg-ink px-2 py-1 text-xs text-surface transition-opacity ' +
              'duration-100 data-ending-style:opacity-0 data-instant:duration-0 data-starting-style:opacity-0'
            }
          >
            {text}
          </TooltipPrimitive.Popup>
        </TooltipPrimitive.Positioner>
      </TooltipPrimitive.Portal>
    </TooltipPrimitive.Root>
  )
}
