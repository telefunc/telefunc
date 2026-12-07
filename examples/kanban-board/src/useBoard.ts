export { useBoard }

import { useEffect, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { live } from '@telefunc/live/tanstack-query'
import type { Status, Task, TaskInput } from './board'
import { api } from './api'

/** A write sent, shown on the board until the live read reaches the revision it returned. */
type Pending = { key: number; apply: (tasks: Task[]) => Task[]; revision?: number }

let nextKey = 0

/** The board's tasks, live, with this tab's writes shown before they commit. */
function useBoard(boardId: string) {
  const { data: rows, isSuccess } = useQuery({
    queryKey: ['board', boardId],
    queryFn: live(api.getBoard, boardId),
    staleTime: Number.POSITIVE_INFINITY,
  })
  // Each row is a task with its board's revision; a board without tasks gives one row with `task: null`, and a board
  // never written to no row.
  const revision = rows?.[0]?.revision ?? 0
  const confirmed: Task[] = rows?.flatMap(({ task }) => (task ? [task] : [])) ?? []
  const [pending, setPending] = useState<Pending[]>([])
  const isShown = ({ revision: committed }: Pending) => committed === undefined || committed > revision
  useEffect(() => {
    setPending((all) => (all.every(isShown) ? all : all.filter(isShown)))
  }, [revision])
  const tasks = pending.filter(isShown).reduce((shown, { apply }) => apply(shown), confirmed)

  /** Shows `apply` at once, and keeps showing it until the live read has the write `send` makes. */
  async function write(apply: Pending['apply'], send: () => Promise<number>): Promise<void> {
    const key = nextKey++
    setPending((all) => [...all, { key, apply }])
    try {
      const committed = await send()
      setPending((all) => all.map((entry) => (entry.key === key ? { ...entry, revision: committed } : entry)))
    } catch (err) {
      setPending((all) => all.filter((entry) => entry.key !== key))
      throw err
    }
  }

  /** Changes the task while it is at the version the write sent: a live read with the write already has it. */
  const change = (id: string, version: number, patch: Partial<Task>) => (shown: Task[]) =>
    shown.map((task) =>
      task.id === id && task.version === version ? { ...task, ...patch, version: task.version + 1 } : task,
    )

  return {
    isLoaded: isSuccess,
    tasks,
    createTask: (task: TaskInput) => {
      const id = crypto.randomUUID()
      const draft = { ...task, id, code: 'TF-…', version: 1, createdAt: Date.now() }
      return write(
        // The live read can reach the new task before `send` returns.
        (shown) => (shown.some((task) => task.id === id) ? shown : [...shown, draft]),
        () => api.createTask({ boardId, id, task }),
      )
    },
    editTask: ({ id, version }: Task, task: TaskInput) =>
      write(change(id, version, task), () => api.editTask({ boardId, id, version, task })),
    moveTask: ({ id, version }: Task, status: Status) =>
      write(change(id, version, { status }), () => api.moveTask({ boardId, id, version, status })),
    deleteTask: ({ id }: Task) =>
      write(
        (shown) => shown.filter((task) => task.id !== id),
        () => api.deleteTask({ boardId, id }),
      ),
    resetBoard: async () => {
      await api.resetBoard(boardId)
    },
  }
}
