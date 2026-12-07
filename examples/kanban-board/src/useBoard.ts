export { useBoard, api }

import '@telefunc/live/wire'
import '@telefunc/room/client'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { live } from '@telefunc/live/tanstack-query'
import { createClient } from 'telefunc/client'
import type { Status, Task, TaskInput } from './board'
import type { Telefunctions } from './worker'

const api = createClient<Telefunctions>()

function useBoard(boardId: string) {
  const queryKey = ['tasks', boardId]
  const queryClient = useQueryClient()
  const { data: tasks = [], isSuccess } = useQuery({ queryKey, queryFn: live(api.getTasks, boardId) })

  /** Shows `change` at once and undoes it if `write` fails; the live query then brings what D1 committed. */
  async function optimistic(change: (tasks: Task[]) => Task[], write: Promise<void>) {
    const previous = queryClient.getQueryData<Task[]>(queryKey)
    queryClient.setQueryData(queryKey, previous && change(previous))
    try {
      await write
    } catch (err) {
      queryClient.setQueryData(queryKey, previous)
      throw err
    }
  }

  return {
    isLoaded: isSuccess,
    tasks,
    createTask(task: TaskInput) {
      const id = crypto.randomUUID()
      const draft = { ...task, id, boardId, code: 'TF-…', createdAt: Date.now() }
      return optimistic((tasks) => [...tasks, draft], api.createTask({ boardId, id, task }))
    },
    editTask: ({ id }: Task, task: TaskInput) =>
      optimistic((tasks) => tasks.map((t) => (t.id === id ? { ...t, ...task } : t)), api.editTask({ id, task })),
    moveTask: ({ id }: Task, status: Status) =>
      optimistic((tasks) => tasks.map((t) => (t.id === id ? { ...t, status } : t)), api.moveTask({ id, status })),
    deleteTask: ({ id }: Task) => optimistic((tasks) => tasks.filter((t) => t.id !== id), api.deleteTask(id)),
    resetBoard: () => api.resetBoard(boardId),
  }
}
