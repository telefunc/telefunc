export { Tabs, TabsList, TabsTrigger, TabsContent }

import { Tabs as TabsPrimitive } from '@base-ui/react/tabs'
import { cn } from 'cn'

function Tabs({ className, ...props }: TabsPrimitive.Root.Props) {
  return <TabsPrimitive.Root className={cn('flex min-h-0 flex-col', className)} {...props} />
}

function TabsList({ className, ...props }: TabsPrimitive.List.Props) {
  return <TabsPrimitive.List className={cn('flex shrink-0 items-center gap-0.5 p-1.5', className)} {...props} />
}

function TabsTrigger({ className, ...props }: TabsPrimitive.Tab.Props) {
  return (
    <TabsPrimitive.Tab
      className={cn(
        'flex h-8 max-sm:h-11 cursor-pointer items-center gap-1.5 rounded-md px-2.5',
        'text-[13px] font-semibold text-soft',
        'hover:text-ink data-active:bg-hover data-active:text-ink',
        className,
      )}
      {...props}
    />
  )
}

function TabsContent({ className, ...props }: TabsPrimitive.Panel.Props) {
  return <TabsPrimitive.Panel className={cn('min-h-0 flex-1 overflow-auto', className)} {...props} />
}
