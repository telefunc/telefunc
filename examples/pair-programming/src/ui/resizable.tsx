export { ResizablePanelGroup, ResizablePanel, ResizableHandle }

import { cn } from 'cn'
import { Group, Panel, Separator, type SeparatorProps } from 'react-resizable-panels'

const ResizablePanelGroup = Group
const ResizablePanel = Panel

/** The gap between two panels, which shows a grip where it can be dragged. */
function ResizableHandle({ className, ...props }: SeparatorProps) {
  return (
    <Separator
      className={cn(
        'group flex shrink-0 items-center justify-center aria-[orientation=vertical]:w-2',
        'aria-[orientation=horizontal]:h-2',
        className,
      )}
      {...props}
    >
      <div
        className={
          'h-8 w-0.5 rounded-full bg-transparent transition-colors group-hover:bg-soft/50 ' +
          'group-active:bg-soft group-focus-visible:bg-focus group-aria-[orientation=horizontal]:h-0.5 ' +
          'group-aria-[orientation=horizontal]:w-8'
        }
      />
    </Separator>
  )
}
