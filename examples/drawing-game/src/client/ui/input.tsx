// From shadcn/ui (Base UI), with our own looks.
export { Input }

import { Input as Base } from '@base-ui/react/input'
import { cn } from 'cn'

function Input({ className, ...props }: Base.Props) {
  return (
    <Base
      className={cn(
        'h-11 w-full min-w-0 rounded-[9px] bg-card border border-(--line) px-4 font-medium text-base outline-none',
        'placeholder:text-muted-foreground',
        className,
      )}
      {...props}
    />
  )
}
