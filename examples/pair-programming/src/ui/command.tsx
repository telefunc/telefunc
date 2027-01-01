export { CommandDialog, CommandInput, CommandList, CommandEmpty, CommandGroup, CommandItem }

import { Dialog } from '@base-ui/react/dialog'
import { cn } from 'cn'
import { Command as CommandPrimitive } from 'cmdk'
import { Search } from 'lucide-react'
import type { ComponentProps, ReactNode } from 'react'

type CommandDialogProps = {
  title: string
  open: boolean
  onOpenChange: (isOpen: boolean) => void
  children: ReactNode
}

function CommandDialog({ title, children, ...props }: CommandDialogProps) {
  return (
    <Dialog.Root {...props}>
      <Dialog.Portal>
        <Dialog.Backdrop
          className={
            'fixed inset-0 z-50 bg-black/25 transition-opacity duration-100 data-ending-style:opacity-0 ' +
            'data-starting-style:opacity-0'
          }
        />
        <Dialog.Popup
          className={cn(
            'fixed sm:top-[12dvh] max-sm:bottom-2 left-1/2 z-50',
            'w-[calc(100%-2rem)] max-w-140 -translate-x-1/2 overflow-hidden',
            'rounded-2xl border border-line bg-raised shadow-2xl outline-hidden',
            'transition-[opacity,scale] duration-100 data-ending-style:scale-98 data-ending-style:opacity-0',
            'data-starting-style:scale-98 data-starting-style:opacity-0',
          )}
        >
          <Dialog.Title className="sr-only">{title}</Dialog.Title>
          <CommandPrimitive label={title} loop>
            {children}
          </CommandPrimitive>
        </Dialog.Popup>
      </Dialog.Portal>
    </Dialog.Root>
  )
}

function CommandInput(props: ComponentProps<typeof CommandPrimitive.Input>) {
  return (
    <div
      className={cn(
        'flex items-center gap-2.5 rounded-t-[15px] border-b border-line px-4',
        'focus-within:outline-2 focus-within:-outline-offset-2 focus-within:outline-focus',
      )}
    >
      <Search className="size-4 text-soft" />
      <CommandPrimitive.Input className="h-12 flex-1 bg-transparent text-sm max-sm:text-base outline-none" {...props} />
    </div>
  )
}

function CommandList(props: ComponentProps<typeof CommandPrimitive.List>) {
  return <CommandPrimitive.List className="max-h-[min(22rem,55dvh)] scroll-py-1.5 overflow-y-auto p-1.5" {...props} />
}

function CommandEmpty(props: ComponentProps<typeof CommandPrimitive.Empty>) {
  return <CommandPrimitive.Empty className="py-8 text-center text-soft" {...props} />
}

function CommandGroup(props: ComponentProps<typeof CommandPrimitive.Group>) {
  return (
    <CommandPrimitive.Group
      className={
        '**:[[cmdk-group-heading]]:px-2.5 **:[[cmdk-group-heading]]:pt-2 **:[[cmdk-group-heading]]:pb-1 ' +
        '**:[[cmdk-group-heading]]:text-xs **:[[cmdk-group-heading]]:text-soft'
      }
      {...props}
    />
  )
}

function CommandItem({ className, ...props }: ComponentProps<typeof CommandPrimitive.Item>) {
  return (
    <CommandPrimitive.Item
      className={cn(
        'flex min-h-9 max-sm:min-h-11 cursor-pointer items-center gap-2.5 rounded-lg px-2.5 select-none',
        'data-[selected=true]:bg-hover [&_svg]:size-4 [&_svg]:text-soft',
        className,
      )}
      {...props}
    />
  )
}
