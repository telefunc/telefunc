export { App }

import { LazyMotion, MotionConfig } from 'motion/react'
import { lazy, Suspense, useEffect, useState, useSyncExternalStore } from 'react'
import { Toaster, toast } from 'sonner'
import { Board } from './Board'
import { Chat } from './Chat'
import type { GameClient, View } from './GameClient'
import { GuessForm } from './GuessForm'
import { Header } from './Header'
import { loadMotion } from './motion'
import { Players } from './Players'
import { DEFAULT_TOOL } from './tool'
import { Button } from './ui/button'
import { artistOf } from './wording'

const Podium = lazy(() => import('./Podium'))
const Tools = lazy(() => import('./Tools'))
const Invite = lazy(() => import('./Invite'))

function App({ client }: { client: GameClient }) {
  const view = useSyncExternalStore(client.subscribe, client.getView)
  useConnectionNotice(client, view)
  return (
    <LazyMotion features={loadMotion} strict>
      <MotionConfig reducedMotion="user">
        <div className="app" data-phase={view.state?.phase} aria-busy={!view.state}>
          <Screen client={client} view={view} />
        </div>
        <Toaster position="top-center" visibleToasts={1} toastOptions={{ className: 'toast' }} />
      </MotionConfig>
    </LazyMotion>
  )
}

function Screen({ client, view }: { client: GameClient; view: View }) {
  const { state, status } = view
  if (status === 'full') return <Closed title="This game is full" text="Twelve people can play together." />
  if (status === 'busy') {
    const text = 'Too many games were opened from your network. Wait a minute, then try again.'
    return <Closed title="Take a short break" text={text} />
  }
  if (state?.phase === 'podium') {
    return (
      <Suspense>
        <Podium client={client} view={view} state={state} />
      </Suspense>
    )
  }
  return <Table client={client} view={view} />
}

/** The drawing, the people, and in the dock what you can do right now. */
function Table({ client, view }: { client: GameClient; view: View }) {
  const [tool, setTool] = useState(DEFAULT_TOOL)
  const { state } = view
  const color = state && artistOf(state)?.color
  useEffect(() => {
    if (color) document.documentElement.style.setProperty('--turn', color)
  }, [color])

  if (!state) {
    return (
      <main className="game-table">
        <div className="stage">
          <div className="paper" />
        </div>
      </main>
    )
  }
  const isMine = state.artist === view.playerId
  const isDrawing = isMine && state.phase === 'drawing'
  return (
    <main className="game-table">
      <div className="top">
        <Header client={client} view={view} state={state} />
      </div>
      <div className="invite">
        <Suspense>
          <Invite />
        </Suspense>
      </div>
      <Board client={client} view={view} state={state} tool={tool} />
      <aside className="side">
        <Players client={client} view={view} state={state} />
        <Chat view={view} state={state} />
      </aside>
      {(isDrawing || !isMine) && (
        <div className="dock">
          {isDrawing && (
            <Suspense>
              <Tools client={client} tool={tool} onPick={setTool} />
            </Suspense>
          )}
          {!isMine && <GuessForm client={client} view={view} state={state} />}
        </div>
      )}
    </main>
  )
}

function Closed({ title, text }: { title: string; text: string }) {
  return (
    <main className="grid h-full place-content-center justify-items-center gap-4 p-6 text-center">
      <h1 className="text-5xl font-extrabold text-balance">{title}</h1>
      <p className="max-w-96 text-lg text-balance">{text}</p>
      <Button size="lg" nativeButton={false} render={<a href="/">Start another game</a>} />
    </main>
  )
}

/** Telefunc reconnects by itself for a minute. After that, it's up to you. */
function useConnectionNotice(client: GameClient, { status }: View) {
  useEffect(() => {
    if (status !== 'reconnecting') return
    const notice = toast.loading('Connection lost. Trying again…', { duration: Infinity })
    return () => {
      toast.dismiss(notice)
    }
  }, [status])
  useEffect(() => {
    if (status !== 'lost') return
    const action = { label: 'Reconnect', onClick: () => void client.join() }
    const notice = toast('Connection lost', { duration: Infinity, action })
    return () => {
      toast.dismiss(notice)
    }
  }, [client, status])
}
