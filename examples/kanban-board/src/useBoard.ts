export { useBoard, api }

import { useMemo, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { watch } from '@telefunc/live/tanstack-query'
import { createClient } from 'telefunc/client'
import type { Status, Task, TaskEditInput, TaskInput } from './board'
import type { Telefunctions } from './worker'

const api = createClient<Telefunctions>()

/** `crypto.randomUUID()` is missing on a page served over plain HTTP. */
function newTaskId(): string {
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), (byte) => byte.toString(16).padStart(2, '0')).join('')
}

function applyPending(base: Task[], ops: Array<(list: Task[]) => Task[]>): Task[] {
  let next = base
  for (const op of ops) next = op(next)
  return next
}

function useBoard(boardId: string) {
  const queryKey = ['tasks', boardId]
  const queryClient = useQueryClient()
  const [pending, setPending] = useState<Array<(list: Task[]) => Task[]>>([])

  const {
    data: confirmed,
    isLoadingError,
    isRefetchError,
    refetch,
  } = useQuery({
    queryKey,
    queryFn: watch(api.getTasks, boardId),
  })

  const name = useQuery({ queryKey: ['name', boardId], queryFn: watch(api.getName, boardId) })

  const tasks = useMemo(() => (confirmed ? applyPending(confirmed, pending) : []), [confirmed, pending])

  // One write at a time, in the order they were made
  const { mutateAsync } = useMutation({
    scope: { id: boardId },
    networkMode: 'always',
    mutationFn: async (write: () => Promise<void>) => {
      await write()
      await queryClient.refetchQueries({ queryKey })
    },
  })

  async function optimistic(change: (tasks: Task[]) => Task[], write: () => Promise<void>) {
    setPending((ops) => [...ops, change])
    try {
      await mutateAsync(write)
    } finally {
      setPending((ops) => ops.filter((op) => op !== change))
    }
  }

  return {
    name: name.data?.[0]?.name ?? 'Board',
    rename: (name: string) => api.renameBoard({ id: boardId, name }),
    isLoaded: confirmed !== undefined,
    isLoadError: isLoadingError,
    isRefetchError,
    retryLoad: () => void refetch(),
    tasks,
    createTask(task: TaskInput) {
      const id = newTaskId()
      const now = Date.now()
      let code = 'SL-…'
      if (tasks.some((row) => row.code.startsWith('TF-'))) code = 'TF-…'
      return optimistic(
        (list) =>
          list.some((row) => row.id === id)
            ? list
            : [...list, { ...task, id, boardId, code, position: now, createdAt: now }],
        () => api.createTask({ boardId, id, task }),
      )
    },
    editTask: ({ id }: Task, task: TaskEditInput) =>
      optimistic(
        (list) => list.map((t) => (t.id === id ? { ...t, ...task } : t)),
        () => api.editTask({ boardId, id, task }),
      ),
    moveTask: ({ id }: Task, status: Status, position: number) =>
      optimistic(
        (list) =>
          list
            .map((t) => (t.id === id ? { ...t, status, position } : t))
            .sort((a, b) => a.position - b.position || a.createdAt - b.createdAt),
        () => api.moveTask({ boardId, id, status, position }),
      ),
    deleteTask: ({ id }: Task) =>
      optimistic(
        (list) => list.filter((t) => t.id !== id),
        () => api.deleteTask({ boardId, id }),
      ),
    restoreTask: ({ id }: Task) =>
      optimistic(
        (list) => list,
        () => api.restoreTask({ boardId, id }),
      ),
    resetBoard: () =>
      optimistic(
        (list) => list,
        () => api.resetBoard(boardId),
      ),
  }
}
