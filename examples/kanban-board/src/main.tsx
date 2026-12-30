import './style.css'
import { StrictMode, useState } from 'react'
import { createRoot } from 'react-dom/client'
import { flushSync } from 'react-dom'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { close } from 'telefunc/client'
import { Board } from './Board'
import { newBoard, openBoard } from './utils/openBoard'

type Theme = 'light' | 'dark'

const queryClient = new QueryClient()
// Leaving a task takes the visitor's caret off it.
queryClient.getQueryCache().subscribe(({ type, query }) => {
  const { data } = query.state
  if (type === 'removed' && query.queryKey[0] === 'task-doc' && data) void close(data)
})

function App({ boardId }: { boardId: string }) {
  const [theme, setTheme] = useState(themeOfPage)

  function toggleTheme() {
    const next: Theme = theme === 'dark' ? 'light' : 'dark'
    try {
      localStorage.setItem('theme', next)
    } catch {}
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

  return <Board boardId={boardId} theme={theme} onToggleTheme={toggleTheme} onNewBoard={newBoard} />
}

/** The theme that the script in `index.html` picked. */
function themeOfPage(): Theme {
  return document.documentElement.dataset.theme === 'dark' ? 'dark' : 'light'
}

const element = document.getElementById('root')
if (!element) throw new Error('Missing #root element.')
const root = createRoot(element)

void start()

async function start() {
  let boardId: string
  try {
    boardId = await openBoard()
  } catch (error) {
    console.error(error)
    root.render(<p className="empty">The board didn’t open. Wait a minute, then reload the page.</p>)
    return
  }
  root.render(
    <StrictMode>
      <QueryClientProvider client={queryClient}>
        <App boardId={boardId} />
      </QueryClientProvider>
    </StrictMode>,
  )
}
