import '@fontsource-variable/instrument-sans/wght.css'
import '@fontsource-variable/jetbrains-mono/wght.css'
import './style.css'
import { StrictMode } from 'react'
import { createRoot } from 'react-dom/client'
import { App } from './App'

const root = document.getElementById('root')
if (!root) throw new Error('Missing #root element.')

// Keep the caret above a phone's keyboard.
const viewport = window.visualViewport
function resize() {
  root?.style.setProperty('--height', `${viewport?.height ?? innerHeight}px`)
}
viewport?.addEventListener('resize', resize)
resize()

createRoot(root).render(
  <StrictMode>
    <App />
  </StrictMode>,
)
