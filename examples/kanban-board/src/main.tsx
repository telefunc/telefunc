import './style.css'
import { createRoot } from 'react-dom/client'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { close, Abort } from 'telefunc/client'
import { Board } from './Board'
import { Unavailable } from './RoomBar'
import { InvalidLink, newBoard, openBoard } from './utils/openBoard'

const queryClient = new QueryClient()
// Leaving a task takes the visitor's caret off it.
queryClient.getQueryCache().subscribe(({ type, query }) => {
  const { data } = query.state
  if (type === 'removed' && query.queryKey[0] === 'task-doc' && data) void close(data)
})

const element = document.getElementById('root')
if (!element) throw new Error('Missing #root element.')
const root = createRoot(element)

void start()

async function start() {
  let boardId: string
  try {
    boardId = await openBoard()
  } catch (error) {
    if (error instanceof InvalidLink) root.render(<Unavailable start={newBoard} />)
    else if (error instanceof Abort) root.render(<Unavailable message={String(error.abortValue)} start={newBoard} />)
    else root.render(<Unavailable message="Can’t reach the board." start={newBoard} retry={start} />)
    return
  }
  root.render(
    <QueryClientProvider client={queryClient}>
      <Board boardId={boardId} />
    </QueryClientProvider>,
  )
}
