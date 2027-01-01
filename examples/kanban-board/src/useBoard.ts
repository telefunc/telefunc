export { useBoard, api }

import { useMemo, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { watch } from '@telefunc/live/tanstack-query'
import { createClient } from 'telefunc/client'
import { moveTo, type Place, type Task, type TaskEditInput, type TaskInput } from './board'
import type { Telefunctions } from './worker'

const api = createClient<Telefunctions>()

/** `crypto.randomUUID()` is missing on a page served over plain HTTP. */
function newTaskId(): string {
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), (byte) => byte.toString(16).padStart(2, '0')).join('')
}

function useBoard(boardId: string) {
  const queryKey = ['tasks', boardId]
  const queryClient = useQueryClient()
  const [pending, setPending] = useState<Array<(list: Task[]) => Task[]>>([])

  const {
    data: confirmed,
    dataUpdatedAt,
    isLoadingError,
    isRefetchError,
    refetch,
  } = useQuery({
    queryKey,
    queryFn: watch(api.getTasks, boardId),
  })

  const name = useQuery({ queryKey: ['name', boardId], queryFn: watch(api.getName, boardId) })

  const tasks = useMemo(() => {
    if (!confirmed) return []
    return pending.reduce((list, change) => change(list), confirmed)
  }, [confirmed, pending])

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
    tasksUpdatedAt: dataUpdatedAt,
    isLoaded: confirmed !== undefined,
    isLoadError: isLoadingError,
    isRefetchError,
    refetch,
    tasks,
    createTask(task: TaskInput) {
      const id = newTaskId()
      const now = Date.now()
      const card = { ...task, id, boardId, code: 'SL-…', position: now, createdAt: now }
      return optimistic(
        (list) => {
          if (list.some((row) => row.id === id)) return list
          return [...list, card]
        },
        () => api.createTask({ boardId, id, task }),
      )
    },
    editTask: ({ id }: Task, task: TaskEditInput) =>
      optimistic(
        (list) =>
          list.map((row) => {
            if (row.id === id) return { ...row, ...task }
            return row
          }),
        () => api.editTask({ boardId, id, task }),
      ),
    moveTask: (place: Place) =>
      optimistic(
        (list) => moveTo(list, place),
        () => api.moveTask({ boardId, ...place }),
      ),
    deleteTask: ({ id }: Task) =>
      optimistic(
        (list) => list.filter((t) => t.id !== id),
        () => api.deleteTask({ boardId, id }),
      ),
    restoreTask: ({ id }: Task) => mutateAsync(() => api.restoreTask({ boardId, id })),
    resetBoard: () => mutateAsync(() => api.resetBoard(boardId)),
  }
}
