import '@fontsource-variable/gabarito/wght.css'
import './style.css'
import { createRoot } from 'react-dom/client'
import { App } from './App'
import { GameClient } from './GameClient'
import { gameIdOfPage } from './storage'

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

const client = new GameClient(gameIdOfPage())
createRoot(root).render(<App client={client} />)
