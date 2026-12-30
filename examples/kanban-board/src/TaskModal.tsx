export { TaskModal, errorMessage }

import { useEffect, useRef, useState, type FormEvent } from 'react'
import { Abort } from 'telefunc/client'
import {
  HTTP_URL,
  LIMITS,
  MAX_TAGS,
  PRIORITIES,
  PRIORITY_LABELS,
  STATUSES,
  STATUS_LABELS,
  initials,
  linkHost,
  type Peer,
  type Priority,
  type Status,
  type Task,
  type TaskEditInput,
  type TaskInput,
} from './board'
import type { Joined } from './Presence'
import { RichTextField } from './RichTextField'
import { readTaskText } from './utils/taskDoc'
import { useTaskSession } from './utils/useTaskSession'

type EditedFields = { status?: Status; priority?: Priority; assignee?: string; url?: string; tagsText?: string }

/** Dialog to create a task (`task` undefined) or edit one collaboratively via `@telefunc/yjs` + TipTap. */
function TaskModal({
  task,
  status,
  joined,
  editors = [],
  onSave,
  onDelete,
  onDismissedError,
  onClose,
}: {
  task: Task | undefined
  status: Status
  joined: Joined | undefined
  /** The others who have this task open. */
  editors: readonly Peer[] | undefined
  onSave: (input: TaskEditInput | TaskInput) => Promise<void>
  onDelete: (() => Promise<void>) | undefined
  onDismissedError: (message: string) => void
  onClose: () => void
}) {
  const dialog = useRef<HTMLDialogElement>(null)
  const formRef = useRef<HTMLFormElement>(null)
  const taskId = task?.id
  const { doc, awareness, isClosed, problem, retry, isOpening } = useTaskSession(taskId, joined)
  const [title, setTitle] = useState(task?.title ?? '')
  const [description, setDescription] = useState(task?.description ?? '')
  const [edited, setEdited] = useState<EditedFields>({})
  const [error, setError] = useState<string>()
  const [isBusy, setIsBusy] = useState(false)

  const isLoading = Boolean(taskId) && !doc
  const isDisabled = isLoading || isBusy
  const isReadOnly = isBusy || isClosed
  const displayStatus = edited.status ?? task?.status ?? status
  const displayPriority = edited.priority ?? task?.priority ?? 'medium'
  const displayAssignee = edited.assignee ?? task?.assignee ?? ''
  const displayUrl = edited.url ?? task?.url ?? ''
  const displayTagsText = edited.tagsText ?? task?.tags.join(', ') ?? ''
  const tags = [
    ...new Set(
      displayTagsText
        .split(',')
        .map((t) => t.trim())
        .filter(Boolean),
    ),
  ]

  useEffect(() => {
    const el = dialog.current
    if (!el) throw new Error('Missing dialog element.')
    if (!el.open) el.showModal()
  }, [])

  async function run(action: () => Promise<void>) {
    setIsBusy(true)
    setError(undefined)
    try {
      await action()
      onClose()
    } catch (err) {
      const message = errorMessage(err)
      if (!dialog.current) {
        onDismissedError(message)
        return
      }
      setError(message)
      setIsBusy(false)
    }
  }

  function submit(event: FormEvent) {
    event.preventDefault()
    if (isDisabled) return
    const text = doc ? readTaskText(doc) : { title: title.trim(), description: description.trim() }
    const trimmedAssignee = displayAssignee.trim()
    const trimmedUrl = displayUrl.trim()
    if (!text.title) return setError('Give the task a title.')
    if (text.title.length > LIMITS.title) {
      return setError(`Title must be at most ${LIMITS.title} characters (${text.title.length}).`)
    }
    if (text.description.length > LIMITS.description) {
      return setError(`Description must be at most ${LIMITS.description} characters (${text.description.length}).`)
    }
    if (trimmedAssignee.length > LIMITS.assignee) {
      return setError(`Assignee must be at most ${LIMITS.assignee} characters (${trimmedAssignee.length}).`)
    }
    if (trimmedUrl.length > LIMITS.url) {
      return setError(`Link must be at most ${LIMITS.url} characters (${trimmedUrl.length}).`)
    }
    if (trimmedUrl && !HTTP_URL.test(trimmedUrl)) {
      return setError('Link must start with http:// or https://.')
    }
    if (tags.length > MAX_TAGS) return setError(`Use at most ${MAX_TAGS} tags.`)
    const longTag = tags.find((tag) => tag.length > LIMITS.tag)
    if (longTag) {
      return setError(`Each tag must be at most ${LIMITS.tag} characters ("${longTag}" is ${longTag.length}).`)
    }

    const input: TaskEditInput | TaskInput = doc
      ? {
          ...(edited.status !== undefined && { status: edited.status }),
          ...(edited.priority !== undefined && { priority: edited.priority }),
          ...(edited.assignee !== undefined && { assignee: trimmedAssignee }),
          ...(edited.tagsText !== undefined && { tags }),
          ...(edited.url !== undefined && { url: trimmedUrl }),
        }
      : {
          ...text,
          status: displayStatus,
          priority: displayPriority,
          assignee: trimmedAssignee,
          tags,
          url: trimmedUrl,
        }
    // The text saves by itself
    if (Object.keys(input).length === 0) return onClose()
    void run(() => onSave(input))
  }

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
      <form ref={formRef} onSubmit={submit}>
        <header className="modal__header">
          <div className="modal__title-row">
            <h2 id="modal-title">{task ? `Edit ${task.code}` : 'New task'}</h2>
            {task?.url && (
              <a className="modal__link" href={task.url} target="_blank" rel="noopener noreferrer">
                {linkHost(task.url)}
                <svg width="11" height="11" viewBox="0 0 12 12" fill="none" aria-hidden>
                  <path
                    d="M4 2.5h5.5V8M9.5 2.5L2.5 9.5"
                    stroke="currentColor"
                    strokeWidth="1.35"
                    strokeLinecap="round"
                    strokeLinejoin="round"
                  />
                </svg>
              </a>
            )}
          </div>
          {editors.length > 0 && (
            <div className="modal__collaborators" aria-label={`Editing with ${editors.map((e) => e.name).join(', ')}`}>
              <span className="modal__collab-label">Editing live</span>
              <div className="avatars">
                {editors.slice(0, 4).map(({ id, name, color, ink }) => (
                  <span key={id} className="avatar avatar--sm" style={{ background: color, color: ink }} title={name}>
                    {initials(name)}
                  </span>
                ))}
              </div>
            </div>
          )}
          <button type="button" className="icon-button" aria-label="Close" onClick={onClose}>
            <svg width="16" height="16" viewBox="0 0 16 16" aria-hidden>
              <path d="M4 4l8 8M12 4l-8 8" stroke="currentColor" strokeWidth="1.5" />
            </svg>
          </button>
        </header>
        {problem ? (
          <div className="modal__error modal__error--row" role="alert">
            <span>{problem}</span>
            {retry && (
              <button type="button" className="button button--subtle" disabled={isOpening} onClick={retry}>
                {doc ? 'Reconnect' : 'Retry'}
              </button>
            )}
          </div>
        ) : (
          isLoading && (
            <p className="modal__status" role="status">
              Connecting to live editor…
            </p>
          )
        )}
        {taskId ? (
          <>
            <div className="modal__field">
              <span className="modal__label">Title</span>
              {doc && awareness ? (
                <RichTextField
                  doc={doc}
                  field="title"
                  awareness={awareness}
                  placeholder="Short summary of the task"
                  autoFocus
                  disabled={isReadOnly}
                  ariaLabel="Title"
                  onSubmit={() => formRef.current?.requestSubmit()}
                />
              ) : (
                <div className="editor editor--single editor--loading" aria-hidden />
              )}
            </div>
            <div className="modal__field">
              <span className="modal__label">Description</span>
              {doc && awareness ? (
                <RichTextField
                  doc={doc}
                  field="description"
                  awareness={awareness}
                  placeholder="Add notes, links, or a checklist…"
                  disabled={isReadOnly}
                  ariaLabel="Description"
                />
              ) : (
                <div className="editor editor--loading" aria-hidden />
              )}
            </div>
          </>
        ) : (
          <>
            <label>
              Title
              <input
                name="title"
                value={title}
                disabled={isBusy}
                onChange={(e) => setTitle(e.target.value)}
                maxLength={LIMITS.title}
                placeholder="Short summary of the task"
                required
                autoFocus
              />
            </label>
            <label>
              Description
              <textarea
                name="description"
                value={description}
                disabled={isBusy}
                onChange={(e) => setDescription(e.target.value)}
                maxLength={LIMITS.description}
                placeholder="Add notes, links, or a checklist…"
                rows={4}
              />
            </label>
          </>
        )}
        <div className="modal__row">
          <label>
            Status
            <select
              name="status"
              value={displayStatus}
              disabled={isDisabled}
              onChange={(event) => setEdited((prev) => ({ ...prev, status: event.target.value as Status }))}
            >
              {STATUSES.map((value) => (
                <option key={value} value={value}>
                  {STATUS_LABELS[value]}
                </option>
              ))}
            </select>
          </label>
          <label>
            Priority
            <select
              name="priority"
              value={displayPriority}
              disabled={isDisabled}
              onChange={(event) => setEdited((prev) => ({ ...prev, priority: event.target.value as Priority }))}
            >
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
          <input
            name="assignee"
            value={displayAssignee}
            disabled={isDisabled}
            onChange={(event) => setEdited((prev) => ({ ...prev, assignee: event.target.value }))}
            maxLength={LIMITS.assignee}
            placeholder="Unassigned"
          />
        </label>
        <label>
          Link
          <input
            name="url"
            value={displayUrl}
            disabled={isDisabled}
            onChange={(event) => setEdited((prev) => ({ ...prev, url: event.target.value }))}
            type="url"
            maxLength={LIMITS.url}
            placeholder="https://..."
          />
        </label>
        <label>
          Tags
          <input
            name="tags"
            value={displayTagsText}
            disabled={isDisabled}
            onChange={(event) => setEdited((prev) => ({ ...prev, tagsText: event.target.value }))}
            placeholder="ux, d1"
          />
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
            {task ? 'Close' : 'Cancel'}
          </button>
          <button type="submit" className="button button--primary" disabled={isDisabled}>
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
