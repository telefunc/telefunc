// From shadcn/ui (Base UI), with our own looks.
export { Input }

import { Input as Base } from '@base-ui/react/input'
import { cn } from 'cn'

function Input({ className, ...props }: Base.Props) {
  return (
    <Base
      className={cn(
        'h-11 w-full min-w-0 rounded-full bg-secondary px-5 font-medium outline-none',
        'placeholder:text-muted-foreground focus-visible:ring-3 focus-visible:ring-ring',
        className,
      )}
      {...props}
    />
  )
}
