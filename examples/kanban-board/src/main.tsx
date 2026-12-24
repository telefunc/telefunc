import './style.css'
import { StrictMode, useEffect, useState } from 'react'
import { createRoot } from 'react-dom/client'
import { flushSync } from 'react-dom'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { close } from 'telefunc/client'
import { Board } from './Board'

const BOARD_ID = /^[a-z0-9][a-z0-9-]{2,39}$/

type Theme = 'light' | 'dark'

const queryClient = new QueryClient()
// Leaving a task takes the visitor off its list of editors.
queryClient.getQueryCache().subscribe(({ type, query }) => {
  const { data } = query.state
  if (type === 'removed' && query.queryKey[0] === 'task-doc' && data) void close(data)
})

function App() {
  const [boardId, setBoardId] = useState(boardIdOfUrl)
  const [theme, setTheme] = useState<Theme>(() => (readStoredTheme() === 'dark' ? 'dark' : 'light'))

  useEffect(() => {
    const onPopState = () => setBoardId(boardIdOfUrl())
    addEventListener('popstate', onPopState)
    return () => removeEventListener('popstate', onPopState)
  }, [])

  useEffect(() => {
    document.documentElement.dataset.theme = theme
    try {
      localStorage.setItem('theme', theme)
    } catch {}
  }, [theme])

  function toggleTheme() {
    const next: Theme = theme === 'dark' ? 'light' : 'dark'
    const apply = () => {
      document.documentElement.classList.add('theme-switching')
      document.documentElement.dataset.theme = next
      flushSync(() => setTheme(next))
      requestAnimationFrame(() => document.documentElement.classList.remove('theme-switching'))
    }
    const doc = document as Document & { startViewTransition?: (cb: () => void) => void }
    if (doc.startViewTransition && !window.matchMedia('(prefers-reduced-motion: reduce)').matches) {
      doc.startViewTransition(apply)
    } else {
      apply()
    }
  }

  function openBoard(next: string) {
    history.pushState(null, '', next === 'public' ? location.pathname : `?board=${next}`)
    setBoardId(next)
  }

  return <Board key={boardId} boardId={boardId} theme={theme} onToggleTheme={toggleTheme} onOpenBoard={openBoard} />
}

function boardIdOfUrl() {
  const value = new URLSearchParams(location.search).get('board')?.trim().toLowerCase() ?? ''
  return BOARD_ID.test(value) ? value : 'public'
}

function readStoredTheme() {
  try {
    return localStorage.getItem('theme')
  } catch {
    return null
  }
}

const root = document.getElementById('root')
if (!root) throw new Error('Missing #root element.')

createRoot(root).render(
  <StrictMode>
    <QueryClientProvider client={queryClient}>
      <App />
    </QueryClientProvider>
  </StrictMode>,
)
