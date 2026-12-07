export { TaskModal, errorMessage }

import { useEffect, useRef, useState, type FormEvent } from 'react'
import { Abort } from 'telefunc/client'
import {
  MAX_TAGS,
  PRIORITIES,
  PRIORITY_LABELS,
  STATUSES,
  STATUS_LABELS,
  type Priority,
  type Status,
  type Task,
  type TaskInput,
} from './board'

/** The dialog to create a task (`task` undefined) or edit one. */
function TaskModal({
  task,
  status,
  onSave,
  onDelete,
  onClose,
}: {
  task: Task | undefined
  status: Status
  onSave: (input: TaskInput) => Promise<void>
  onDelete: (() => Promise<void>) | undefined
  onClose: () => void
}) {
  const dialog = useRef<HTMLDialogElement>(null)
  const [draft, setDraft] = useState({
    title: task?.title ?? '',
    description: task?.description ?? '',
    status: task?.status ?? status,
    priority: task?.priority ?? 'medium',
    assignee: task?.assignee ?? '',
    tags: task?.tags.join(', ') ?? '',
  })
  const [error, setError] = useState<string>()
  const [isBusy, setIsBusy] = useState(false)
  const tags = [
    ...new Set(
      draft.tags
        .split(',')
        .map((tag) => tag.trim())
        .filter(Boolean),
    ),
  ]

  useEffect(() => {
    dialog.current!.showModal()
  }, [])

  async function run(action: () => Promise<void>) {
    setIsBusy(true)
    setError(undefined)
    try {
      await action()
      onClose()
    } catch (err) {
      setError(errorMessage(err))
      setIsBusy(false)
    }
  }

  function submit(event: FormEvent) {
    event.preventDefault()
    const input: TaskInput = {
      title: draft.title.trim(),
      description: draft.description.trim(),
      status: draft.status as Status,
      priority: draft.priority as Priority,
      assignee: draft.assignee.trim(),
      tags,
    }
    if (!input.title) return setError('Give the task a title.')
    if (tags.length > MAX_TAGS) return setError(`Use at most ${MAX_TAGS} tags.`)
    if (tags.some((tag) => tag.length > 20)) return setError('Keep each tag under 20 characters.')
    void run(() => onSave(input))
  }

  const field = (name: keyof typeof draft) => ({
    name,
    value: draft[name],
    onChange: (event: { target: { value: string } }) => setDraft({ ...draft, [name]: event.target.value }),
  })

  return (
    <dialog
      ref={dialog}
      className="modal"
      aria-labelledby="modal-title"
      onCancel={(event) => {
        event.preventDefault()
        onClose()
      }}
    >
      <form onSubmit={submit}>
        <header className="modal__header">
          <h2 id="modal-title">{task ? `Edit ${task.code}` : 'New task'}</h2>
          <button type="button" className="icon-button" aria-label="Close" onClick={onClose}>
            <svg width="16" height="16" viewBox="0 0 16 16" aria-hidden>
              <path d="M4 4l8 8M12 4l-8 8" stroke="currentColor" strokeWidth="1.5" />
            </svg>
          </button>
        </header>
        <label>
          Title
          <input {...field('title')} maxLength={80} required autoFocus />
        </label>
        <label>
          Description
          <textarea {...field('description')} maxLength={500} rows={4} />
        </label>
        <div className="modal__row">
          <label>
            Status
            <select {...field('status')}>
              {STATUSES.map((value) => (
                <option key={value} value={value}>
                  {STATUS_LABELS[value]}
                </option>
              ))}
            </select>
          </label>
          <label>
            Priority
            <select {...field('priority')}>
              {PRIORITIES.map((value) => (
                <option key={value} value={value}>
                  {PRIORITY_LABELS[value]}
                </option>
              ))}
            </select>
          </label>
        </div>
        <label>
          Assignee
          <input {...field('assignee')} maxLength={40} placeholder="Unassigned" />
        </label>
        <label>
          Tags
          <input {...field('tags')} placeholder="ux, d1" />
          <span className={tags.length > MAX_TAGS ? 'hint hint--error' : 'hint'}>
            Comma-separated, {tags.length}/{MAX_TAGS}
          </span>
        </label>
        {error && (
          <p className="modal__error" role="alert">
            {error}
          </p>
        )}
        <footer className="modal__footer">
          {onDelete && (
            <button
              type="button"
              className="button button--ghost button--danger"
              disabled={isBusy}
              onClick={() => run(onDelete)}
            >
              Delete
            </button>
          )}
          <button type="button" className="button button--ghost" onClick={onClose}>
            Cancel
          </button>
          <button type="submit" className="button button--primary" disabled={isBusy}>
            {isBusy ? 'Saving…' : task ? 'Save' : 'Create task'}
          </button>
        </footer>
      </form>
    </dialog>
  )
}

/** What to tell the user about a failed write. */
function errorMessage(err: unknown): string {
  if (err instanceof Abort && typeof err.abortValue === 'string') return err.abortValue
  return "Couldn't save. Check your connection and try again."
}
