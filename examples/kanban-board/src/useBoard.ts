export { useBoard, api }

import { useRef } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { live } from '@telefunc/live/tanstack-query'
import { createClient } from 'telefunc/client'
import type { Status, Task, TaskInput } from './board'
import type { Telefunctions } from './worker'

const api = createClient<Telefunctions>()

function useBoard(boardId: string) {
  const queryKey = ['tasks', boardId]
  const queryClient = useQueryClient()
  const pendingWrites = useRef(0)
  const writeQueue = useRef(Promise.resolve())
  const liveQueryFn = live(api.getTasks, boardId)

  const { data: tasks = [], isSuccess } = useQuery({
    queryKey,
    queryFn: async (context) => {
      const data = await liveQueryFn(context)
      // Keep optimistic edits steady while local writes are still in flight; the final settle reconciles with D1.
      if (pendingWrites.current > 0) return queryClient.getQueryData<Task[]>(queryKey) ?? data
      return data
    },
  })

  /** Applies `change` optimistically, serializes writes in order, and reconciles with D1 once all local writes settle. */
  async function optimistic(change: (tasks: Task[]) => Task[], write: () => Promise<void>) {
    pendingWrites.current += 1
    void queryClient.cancelQueries({ queryKey })
    queryClient.setQueryData<Task[]>(queryKey, (current) => (current ? change(current) : current))
    const run = writeQueue.current.then(write, write)
    writeQueue.current = run.catch(() => {})
    try {
      await run
    } finally {
      pendingWrites.current -= 1
      if (pendingWrites.current === 0) void queryClient.invalidateQueries({ queryKey })
    }
  }

  return {
    isLoaded: isSuccess,
    tasks,
    createTask(task: TaskInput) {
      const id = crypto.randomUUID()
      const now = Date.now()
      const optimisticTask = { ...task, id, boardId, code: 'TF-…', position: now, createdAt: now }
      return optimistic(
        (tasks) => [...tasks, optimisticTask],
        () => api.createTask({ boardId, id, task }),
      )
    },
    editTask: ({ id }: Task, task: TaskInput) =>
      optimistic(
        (tasks) => tasks.map((t) => (t.id === id ? { ...t, ...task } : t)),
        () => api.editTask({ id, task }),
      ),
    moveTask: ({ id }: Task, status: Status, position: number) =>
      optimistic(
        (tasks) =>
          tasks
            .map((t) => (t.id === id ? { ...t, status, position } : t))
            .sort((a, b) => a.position - b.position || a.createdAt - b.createdAt),
        () => api.moveTask({ id, status, position }),
      ),
    deleteTask: ({ id }: Task) =>
      optimistic(
        (tasks) => tasks.filter((t) => t.id !== id),
        () => api.deleteTask(id),
      ),
    resetBoard: () => api.resetBoard(boardId),
  }
}
