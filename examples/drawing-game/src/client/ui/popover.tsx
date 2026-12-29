// From shadcn/ui (Base UI), with our own looks.
export { Popover, PopoverTrigger, PopoverContent, PopoverTitle, PopoverDescription }

import { Popover as Base } from '@base-ui/react/popover'
import { cn } from 'cn'

const Popover = Base.Root
const PopoverTrigger = Base.Trigger

function PopoverContent({ className, ...props }: Base.Popup.Props) {
  return (
    <Base.Portal>
      <Base.Positioner className="z-50" align="end" sideOffset={10} collisionPadding={12}>
        <Base.Popup
          className={cn(
            'origin-(--transform-origin) rounded-3xl bg-popover p-5 text-popover-foreground shadow-float',
            'outline-none transition-[scale,opacity] duration-200',
            'data-ending-style:scale-95 data-ending-style:opacity-0',
            'data-starting-style:scale-95 data-starting-style:opacity-0',
            className,
          )}
          {...props}
        />
      </Base.Positioner>
    </Base.Portal>
  )
}

function PopoverTitle({ className, ...props }: Base.Title.Props) {
  return <Base.Title className={cn('text-xl font-bold', className)} {...props} />
}

function PopoverDescription({ className, ...props }: Base.Description.Props) {
  return <Base.Description className={cn('text-muted-foreground', className)} {...props} />
}
