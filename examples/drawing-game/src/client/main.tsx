import '@fontsource-variable/gabarito/wght.css'
import './style.css'
import { createRoot } from 'react-dom/client'
import { App } from './App'
import { GameClient } from './GameClient'
import { gameIdOfPage, newGame } from './storage'
import { Unavailable } from './RoomBar'

const root = document.getElementById('root')
if (!root) throw new Error('Missing #root.')

// The part of the page that an on-screen keyboard leaves visible.
const viewport = window.visualViewport
const fit = () => {
  const height = viewport?.height ?? innerHeight
  document.documentElement.style.setProperty('--height', `${height}px`)
}
viewport?.addEventListener('resize', fit)
fit()

const app = createRoot(root)
const gameId = gameIdOfPage()
if (/^[a-z0-9]{20}$/.test(gameId)) app.render(<App client={new GameClient(gameId)} />)
else app.render(<Unavailable start={newGame} />)
