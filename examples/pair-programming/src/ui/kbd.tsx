export { Kbd }

import { cn } from 'cn'
import type { ComponentProps } from 'react'

const IS_APPLE = /Mac|iPhone|iPad/.test(navigator.userAgent)
const NAMES: Record<string, string> = { Mod: 'Ctrl', Enter: '↵' }
if (IS_APPLE) NAMES.Mod = '⌘'

/** The keys that do what's beside them, as `Mod+K`. */
function Kbd({ keys, className, ...props }: ComponentProps<'kbd'> & { keys: string }) {
  return (
    <kbd className={cn('hidden gap-0.5 font-sans text-[11px] sm:inline-flex', className)} {...props}>
      {keys.split('+').map((key) => (
        <span key={key}>{NAMES[key] ?? key}</span>
      ))}
    </kbd>
  )
}
