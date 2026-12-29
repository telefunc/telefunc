export { App }

import { LazyMotion, MotionConfig } from 'motion/react'
import { Toaster } from 'sonner'
import { Button } from './ui/button'
import { TooltipProvider } from './ui/tooltip'
import { openAnotherRoom, useVisit } from './visit'
import { Workspace } from './Workspace'

const TOAST = 'mx-auto w-fit! rounded-lg border border-line bg-raised px-3 py-2 text-[13px] shadow-md'

// Loads after the page shows
const loadAnimations = async () => (await import('./animations')).default

function App() {
  const { session, refusal, isAway } = useVisit()
  return (
    <MotionConfig reducedMotion="user">
      <LazyMotion features={loadAnimations} strict>
        <TooltipProvider delay={300}>
          {refusal && <Refusal text={refusal} />}
          {!refusal && !session && <p className="grid h-dvh place-items-center">Opening the room…</p>}
          {!refusal && session && <Workspace session={session} isAway={isAway} />}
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
function Refusal({ text }: { text: string }) {
  return (
    <main className="grid h-dvh place-content-center justify-items-center gap-4 p-6 text-center">
      <h1 className="max-w-80 text-base font-medium text-balance">{text}</h1>
      <div className="flex gap-2">
        <Button variant="solid" onClick={openAnotherRoom}>
          Open a new room
        </Button>
        <Button onClick={() => location.reload()}>Try again</Button>
      </div>
    </main>
  )
}
