export { useBoard, api }

import { useRef } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { live } from '@telefunc/live/tanstack-query'
import { createClient } from 'telefunc/client'
import type { Status, Task, TaskEditInput, TaskInput } from './board'
import type { Telefunctions } from './worker'

const api = createClient<Telefunctions>()

function applyPending(base: Task[], ops: Array<(list: Task[]) => Task[]>): Task[] {
  let next = base
  for (const op of ops) next = op(next)
  return next
}

function useBoard(boardId: string) {
  const queryKey = ['tasks', boardId]
  const queryClient = useQueryClient()
  const inFlight = useRef(0)
  const queue = useRef(Promise.resolve())
  const boardStateRef = useRef({
    boardId,
    confirmed: queryClient.getQueryData<Task[]>(queryKey),
    pending: [] as Array<(list: Task[]) => Task[]>,
  })
  if (boardStateRef.current.boardId !== boardId) {
    boardStateRef.current = { boardId, confirmed: queryClient.getQueryData<Task[]>(queryKey), pending: [] }
  }
  const liveQueryFn = live(api.getTasks, boardId)

  const {
    data: tasks,
    isLoadingError,
    refetch,
  } = useQuery({
    queryKey,
    queryFn: async (context) => {
      const boardState = boardStateRef.current
      const data = await liveQueryFn(context)
      boardState.confirmed = data
      if (inFlight.current === 0) {
        boardState.pending = []
        return data
      }
      // Keep optimistic edits steady while local writes are still in flight; the final settle reconciles with D1.
      return applyPending(data, boardState.pending)
    },
  })

  async function optimistic(change: (tasks: Task[]) => Task[], write: () => Promise<void>) {
    const boardState = boardStateRef.current
    inFlight.current += 1
    boardState.pending.push(change)
    void queryClient.cancelQueries({ queryKey })
    queryClient.setQueryData<Task[]>(queryKey, (current) => {
      const base = boardState.confirmed ?? current
      return base ? applyPending(base, boardState.pending) : current
    })
    const prev = queue.current
    let release!: () => void
    queue.current = new Promise<void>((resolve) => {
      release = resolve
    })
    try {
      await prev
      await write()
    } catch (err) {
      const index = boardState.pending.indexOf(change)
      if (index !== -1) boardState.pending.splice(index, 1)
      if (boardState.confirmed) {
        queryClient.setQueryData<Task[]>(queryKey, applyPending(boardState.confirmed, boardState.pending))
      }
      throw err
    } finally {
      release()
      inFlight.current -= 1
      if (inFlight.current === 0) void queryClient.invalidateQueries({ queryKey })
    }
  }

  return {
    isLoaded: tasks !== undefined,
    isLoadError: isLoadingError,
    retryLoad: () => void refetch(),
    tasks: tasks ?? [],
    createTask(task: TaskInput) {
      const id = crypto.randomUUID()
      const now = Date.now()
      return optimistic(
        (list) =>
          list.some((row) => row.id === id)
            ? list
            : [...list, { ...task, id, boardId, code: 'TF-…', position: now, createdAt: now }],
        () => api.createTask({ boardId, id, task }),
      )
    },
    editTask: ({ id }: Task, task: TaskEditInput) =>
      optimistic(
        (list) => list.map((t) => (t.id === id ? { ...t, ...task } : t)),
        () => api.editTask({ id, task }),
      ),
    moveTask: ({ id }: Task, status: Status, position: number) =>
      optimistic(
        (list) =>
          list
            .map((t) => (t.id === id ? { ...t, status, position } : t))
            .sort((a, b) => a.position - b.position || a.createdAt - b.createdAt),
        () => api.moveTask({ id, status, position }),
      ),
    deleteTask: ({ id }: Task) =>
      optimistic(
        (list) => list.filter((t) => t.id !== id),
        () => api.deleteTask(id),
      ),
    resetBoard: () => api.resetBoard(boardId),
  }
}
