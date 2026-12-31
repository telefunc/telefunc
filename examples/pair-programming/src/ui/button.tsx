export { Button }

import { Button as ButtonPrimitive } from '@base-ui/react/button'
import { cva, type VariantProps } from 'class-variance-authority'
import { cn } from 'cn'

const buttonVariants = cva(
  'inline-flex shrink-0 cursor-pointer items-center justify-center gap-1.5 rounded-[9px] text-sm ' +
    'font-semibold whitespace-nowrap transition-transform active:scale-96 select-none disabled:opacity-45 ' +
    '[&_svg]:size-3.5 [&_svg]:shrink-0',
  {
    variants: {
      variant: {
        solid: 'bg-ink text-surface hover:bg-ink/85',
        outline: 'border border-line bg-surface shadow-xs hover:bg-hover aria-expanded:bg-hover',
        ghost: 'text-soft hover:bg-hover hover:text-ink aria-expanded:bg-hover aria-expanded:text-ink',
      },
      size: { default: 'h-9 max-sm:h-11 px-3', small: 'h-8 max-sm:h-11 px-2', icon: 'size-9 max-sm:size-11' },
    },
    defaultVariants: { variant: 'outline', size: 'default' },
  },
)

type Props = ButtonPrimitive.Props & VariantProps<typeof buttonVariants>

function Button({ className, variant, size, ...props }: Props) {
  return <ButtonPrimitive className={cn(buttonVariants({ variant, size }), className)} {...props} />
}
