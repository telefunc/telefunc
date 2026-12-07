import './style.css'
import { StrictMode, useEffect, useState } from 'react'
import { createRoot } from 'react-dom/client'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { BoardId } from './board'
import { Board } from './Board'

type Theme = 'light' | 'dark'

const queryClient = new QueryClient()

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

  function openBoard(next: string) {
    history.pushState(null, '', next === 'public' ? location.pathname : `?board=${next}`)
    setBoardId(next)
  }

  return (
    <Board
      key={boardId}
      boardId={boardId}
      theme={theme}
      onToggleTheme={() => setTheme(theme === 'dark' ? 'light' : 'dark')}
      onOpenBoard={openBoard}
    />
  )
}

function boardIdOfUrl() {
  const parsed = BoardId.safeParse(new URLSearchParams(location.search).get('board'))
  return parsed.success ? parsed.data : 'public'
}

function readStoredTheme() {
  try {
    return localStorage.getItem('theme')
  } catch {
    return null
  }
}

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    <QueryClientProvider client={queryClient}>
      <App />
    </QueryClientProvider>
  </StrictMode>,
)
