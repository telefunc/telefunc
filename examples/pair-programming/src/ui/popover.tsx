export { Popover, PopoverTrigger, PopoverContent, PopoverTitle }

import { Popover as PopoverPrimitive } from '@base-ui/react/popover'
import { cn } from 'cn'

const Popover = PopoverPrimitive.Root
const PopoverTrigger = PopoverPrimitive.Trigger

type PopoverContentProps = PopoverPrimitive.Popup.Props & { align?: PopoverPrimitive.Positioner.Props['align'] }

function PopoverContent({ className, align, ...props }: PopoverContentProps) {
  return (
    <PopoverPrimitive.Portal>
      <PopoverPrimitive.Positioner align={align} sideOffset={6} collisionPadding={8} className="isolate z-50">
        <PopoverPrimitive.Popup
          className={cn(
            'w-72 origin-(--transform-origin) rounded-xl border border-line bg-raised p-3 shadow-lg',
            'outline-hidden transition-[opacity,scale] duration-100 data-ending-style:scale-97',
            'data-ending-style:opacity-0 data-starting-style:scale-97 data-starting-style:opacity-0',
            className,
          )}
          {...props}
        />
      </PopoverPrimitive.Positioner>
    </PopoverPrimitive.Portal>
  )
}

function PopoverTitle({ className, ...props }: PopoverPrimitive.Title.Props) {
  return <PopoverPrimitive.Title className={cn('font-medium', className)} {...props} />
}
