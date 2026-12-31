export { App }

import { LazyMotion, MotionConfig } from 'motion/react'
import { lazy, Suspense, useEffect, useState, useSyncExternalStore } from 'react'
import { Toaster } from 'sonner'
import { Board } from './Board'
import type { GameState } from '../shared'
import { Chat } from './Chat'
import type { GameClient, View } from './GameClient'
import { GuessForm } from './GuessForm'
import { Header } from './Header'
import { loadMotion } from './motion'
import { Players } from './Players'
import { DEFAULT_TOOL } from './tool'
import Tools from './Tools'
import { GameBar } from './GameBar'
import { newGame } from './storage'
import { Connection, Unavailable } from './RoomBar'
import { artistOf } from './wording'

const Podium = lazy(() => import('./Podium'))

function App({ client }: { client: GameClient }) {
  const view = useSyncExternalStore(client.subscribe, client.getView)
  return (
    <LazyMotion features={loadMotion} strict>
      <MotionConfig reducedMotion="user">
        <div className="app" data-phase={view.state?.phase} aria-busy={!view.state}>
          <Screen client={client} view={view} />
        </div>
        <Toaster
          position="top-center"
          offset={66}
          mobileOffset={66}
          visibleToasts={1}
          toastOptions={{ className: 'toast' }}
        />
      </MotionConfig>
    </LazyMotion>
  )
}

function Screen({ client, view }: { client: GameClient; view: View }) {
  const { state, status } = view
  const retry = () => void client.join()
  if (status === 'full')
    return <Unavailable message="This game is full. Up to 12 people can play." start={newGame} retry={retry} />
  if (status === 'busy') {
    const message = 'Too many games opened at once. Try again in a minute.'
    return <Unavailable message={message} start={newGame} retry={retry} />
  }
  if (!state) {
    if (status === 'lost') return <Unavailable message="Can’t reach the game." start={newGame} retry={retry} />
    return (
      <div className="opening">
        <img src="/telefunc.svg" width="36" height="36" alt="Opening…" />
      </div>
    )
  }
  return (
    <>
      <GameBar state={state} view={view} />
      {status === 'reconnecting' && <Connection />}
      {status === 'lost' && <Connection message="Connection lost" retry={retry} />}
      {state.phase === 'podium' && (
        <Suspense>
          <Podium client={client} view={view} state={state} />
        </Suspense>
      )}
      {state.phase !== 'podium' && <Table client={client} view={view} state={state} />}
    </>
  )
}

/** The drawing, the people, and in the dock what you can do right now. */
function Table({ client, view, state }: { client: GameClient; view: View; state: GameState }) {
  const [tool, setTool] = useState(DEFAULT_TOOL)
  const color = artistOf(state)?.color
  useEffect(() => {
    if (color) document.documentElement.style.setProperty('--turn', color)
  }, [color])

  const isMine = state.artist === view.playerId
  const isDrawing = isMine && state.phase === 'drawing'
  return (
    <main className="game-table">
      <div className="top">
        <Header client={client} view={view} state={state} />
      </div>
      <Board client={client} view={view} state={state} tool={tool} />
      <aside className="side">
        <Players client={client} view={view} state={state} />
        <Chat view={view} state={state} />
      </aside>
      {(isDrawing || !isMine) && (
        <div className="dock">
          {isDrawing && <Tools client={client} tool={tool} onPick={setTool} />}
          {!isMine && <GuessForm client={client} view={view} state={state} />}
        </div>
      )}
    </main>
  )
}
