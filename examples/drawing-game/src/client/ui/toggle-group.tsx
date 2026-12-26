// From shadcn/ui (Base UI), with our own looks.
export { ToggleGroup, ToggleGroupItem }

import { Toggle } from '@base-ui/react/toggle'
import { ToggleGroup as Base } from '@base-ui/react/toggle-group'
import { cn } from 'cn'

function ToggleGroup({ className, ...props }: Base.Props<string>) {
  return <Base className={cn('flex items-center', className)} {...props} />
}

function ToggleGroupItem({ className, ...props }: Toggle.Props<string>) {
  return (
    <Toggle
      className={cn(
        'grid cursor-pointer place-items-center outline-none transition-[scale,background-color,box-shadow]',
        'duration-150 focus-visible:ring-3 focus-visible:ring-ring active:scale-90 [&_svg]:size-5',
        className,
      )}
      {...props}
    />
  )
}
