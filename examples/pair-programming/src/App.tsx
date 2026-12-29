export { App }

import { LazyMotion, MotionConfig } from 'motion/react'
import { Toaster } from 'sonner'
import { openAnotherRoom, useSession } from './session'
import { Button } from './ui/button'
import { TooltipProvider } from './ui/tooltip'
import { Workspace } from './Workspace'

const TOAST = 'mx-auto w-fit! rounded-lg border border-line bg-raised px-3 py-2 text-[13px] shadow-md'

// Loads after the page shows
const loadAnimations = async () => (await import('./animations')).default

function App() {
  const { session, refusal, isOpening, reopen } = useSession()
  return (
    <MotionConfig reducedMotion="user">
      <LazyMotion features={loadAnimations} strict>
        <TooltipProvider delay={300}>
          {!session && !refusal && <p className="grid h-dvh place-items-center">Opening the room…</p>}
          {!session && refusal && <Refusal text={refusal} isOpening={isOpening} onRetry={reopen} />}
          {session && <Workspace session={session} refusal={refusal} isOpening={isOpening} onReconnect={reopen} />}
          <Toaster
            position="top-center"
            offset={5}
            mobileOffset={5}
            toastOptions={{ unstyled: true, className: TOAST }}
          />
        </TooltipProvider>
      </LazyMotion>
    </MotionConfig>
  )
}

/** Why this page isn't in the room, and what to do about it. */
function Refusal({ text, isOpening, onRetry }: { text: string; isOpening: boolean; onRetry: () => void }) {
  return (
    <main className="grid h-dvh place-content-center justify-items-center gap-4 p-6 text-center">
      <h1 className="max-w-80 text-base font-medium text-balance">{text}</h1>
      <div className="flex gap-2">
        <Button variant="solid" onClick={openAnotherRoom}>
          Open a new room
        </Button>
        <Button onClick={onRetry} disabled={isOpening}>
          Try again
        </Button>
      </div>
    </main>
  )
}
