export { App }

import { LazyMotion, MotionConfig } from 'motion/react'
import { Toaster } from 'sonner'
import { openAnotherRoom, useSession } from './session'
import { Unavailable } from './RoomBar'
import { Workspace } from './Workspace'

const TOAST = 'inset-x-0 mx-auto w-fit! rounded-lg border border-line bg-raised px-3 py-2 text-[13px] shadow-md'

// Loads after the page shows
const loadAnimations = async () => (await import('./animations')).default

function App() {
  const { session, refusal, isOpening, reopen, invalid } = useSession()
  if (invalid) return <Unavailable start={openAnotherRoom} />
  return (
    <MotionConfig reducedMotion="user">
      <LazyMotion features={loadAnimations} strict>
        {!session && !refusal && (
          <div className="opening">
            <img src="/telefunc.svg" width="36" height="36" alt="Opening…" />
          </div>
        )}
        {!session && refusal && (
          <Unavailable message={refusal} start={openAnotherRoom} busy={isOpening} retry={reopen} />
        )}
        {session && <Workspace session={session} isOpening={isOpening} onReconnect={reopen} />}
        <Toaster
          className="max-[601px]:w-auto!"
          position="bottom-center"
          offset={20}
          mobileOffset={20}
          toastOptions={{ unstyled: true, className: TOAST }}
        />
      </LazyMotion>
    </MotionConfig>
  )
}
