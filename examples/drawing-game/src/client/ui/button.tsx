// From shadcn/ui (Base UI), with our own looks.
export { Button }

import { Button as Base } from '@base-ui/react/button'
import { cva, type VariantProps } from 'class-variance-authority'
import { cn } from 'cn'

const looks = cva(
  [
    'inline-flex shrink-0 cursor-pointer items-center justify-center gap-2 rounded-full font-semibold',
    'whitespace-nowrap outline-none transition-[scale,background-color,opacity] duration-150 select-none',
    'focus-visible:ring-3 focus-visible:ring-ring active:scale-96',
    'disabled:pointer-events-none disabled:opacity-60 [&_svg]:size-5 [&_svg]:shrink-0',
  ],
  {
    variants: {
      variant: {
        default: 'bg-primary text-primary-foreground hover:bg-primary/85',
        secondary: 'bg-secondary text-foreground hover:bg-secondary/75',
        ghost: 'hover:bg-secondary',
      },
      size: { default: 'h-11 px-5', lg: 'h-13 px-7 text-lg', icon: 'size-11' },
    },
    defaultVariants: { variant: 'default', size: 'default' },
  },
)

function Button({ className, variant, size, ...props }: Base.Props & VariantProps<typeof looks>) {
  return <Base className={cn(looks({ variant, size }), className)} {...props} />
}
