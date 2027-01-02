// From shadcn/ui (Base UI), with our own looks.
export { TooltipProvider, Hint }

import { Tooltip as Base } from '@base-ui/react/tooltip'
import type { ReactElement } from 'react'

const TooltipProvider = Base.Provider

/** Names a button that shows only an icon. */
function Hint({ label, children }: { label: string; children: ReactElement }) {
  return (
    <Base.Root>
      <Base.Trigger render={children} aria-label={label} />
      <Base.Portal>
        <Base.Positioner className="z-50" sideOffset={8}>
          <Base.Popup
            className={
              'origin-(--transform-origin) rounded-lg bg-primary px-2.5 py-1 text-sm font-medium ' +
              'text-primary-foreground transition-[scale,opacity] duration-150 ' +
              'data-starting-style:scale-90 data-starting-style:opacity-0 data-ending-style:opacity-0'
            }
          >
            {label}
          </Base.Popup>
        </Base.Positioner>
      </Base.Portal>
    </Base.Root>
  )
}
