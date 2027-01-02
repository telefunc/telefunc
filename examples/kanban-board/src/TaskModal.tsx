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
import { useDialog } from './utils/useDialog'
import { useTaskSession } from './utils/useTaskSession'

type EditedFields = { status?: Status; priority?: Priority; assignee?: string; url?: string; tagsText?: string }

/** Dialog to create a task (`task` undefined) or edit one collaboratively via `@telefunc/yjs` + TipTap. */
function TaskModal({
  task,
  listedAt,
  status,
  joined,
  editors = [],
  onCreate,
  onEdit,
  onDelete,
  onDismissedError,
  onClose,
}: {
  task: Task | undefined
  listedAt: number | undefined
  status: Status
  joined: Joined | undefined
  /** The others who have this task open. */
  editors: readonly Peer[] | undefined
  onCreate: (input: TaskInput) => Promise<void>
  onEdit: (task: Task, input: TaskEditInput) => Promise<void>
  onDelete: (task: Task) => Promise<void>
  onDismissedError: (message: string) => void
  onClose: () => void
}) {
  const { dialog, dismiss } = useDialog(onClose)
  const formRef = useRef<HTMLFormElement>(null)
  const { doc, awareness, isClosed, problem, retry, isOpening } = useTaskSession(task?.id, joined, listedAt)
  const [title, setTitle] = useState(task?.title ?? '')
  const [description, setDescription] = useState(task?.description ?? '')
  const [edited, setEdited] = useState<EditedFields>({})
  const [error, setError] = useState<string>()
  const [isBusy, setIsBusy] = useState(false)

  const editor = doc && awareness && { doc, awareness, disabled: isBusy || isClosed }
  let heading = 'New task'
  if (task) heading = `Edit ${task.code}`
  let retryLabel = 'Retry'
  if (doc) retryLabel = 'Reconnect'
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
  let hint = 'hint'
  if (tags.length > MAX_TAGS) hint += ' hint--error'
  const assignee = displayAssignee.trim()
  let url = displayUrl.trim()
  if (url && !HTTP_URL.test(url)) url = `https://${url}`

  useEffect(() => doc?.onError(() => setError('That was too much text at once, so it was undone.')), [doc])

  async function run(action: () => Promise<void>) {
    setIsBusy(true)
    setError(undefined)
    try {
      await action()
      void dismiss()
    } catch (err) {
      showError(errorMessage(err))
      setIsBusy(false)
    }
  }

  function showError(message: string) {
    if (dialog.current === null || dialog.current.inert) onDismissedError(message)
    else setError(message)
  }

  function findProblem(): string | undefined {
    if (!task && !title.trim()) return 'Give the task a title.'
    if (tags.length > MAX_TAGS) return `Use at most ${MAX_TAGS} tags.`
    const longTag = tags.find((tag) => tag.length > LIMITS.tag)
    if (longTag) return `Each tag must be at most ${LIMITS.tag} characters ("${longTag}" is ${longTag.length}).`
  }

  function submit(event: FormEvent) {
    event.preventDefault()
    if (isBusy) return
    const problem = findProblem()
    if (problem) return setError(problem)
    if (task) return leave()
    const text = { title: title.trim(), description: description.trim() }
    const input = { ...text, status: displayStatus, priority: displayPriority, assignee, tags, url }
    void run(() => onCreate(input))
  }

  function leave() {
    void dismiss()
    void saveEdited()
  }

  /** An existing task saves each field as the visitor leaves it. */
  async function saveEdited() {
    if (!task || Object.keys(edited).length === 0) return
    const problem = findProblem()
    if (problem) return showError(problem)
    setEdited({})
    const isSaved = await save(task, {
      ...(edited.assignee !== undefined && { assignee }),
      ...(edited.tagsText !== undefined && { tags }),
      ...(edited.url !== undefined && { url }),
    })
    if (isSaved === false) setEdited((newer) => ({ ...edited, ...newer }))
  }

  function choose(choice: Pick<EditedFields, 'status' | 'priority'>) {
    if (task) void save(task, choice)
    else setEdited((prev) => ({ ...prev, ...choice }))
  }

  async function save(task: Task, input: TaskEditInput): Promise<boolean> {
    setError(undefined)
    try {
      await onEdit(task, input)
      return true
    } catch (err) {
      showError(errorMessage(err))
      return false
    }
  }

  return (
    <dialog
      ref={dialog}
      className="modal"
      aria-labelledby="modal-title"
      onCancel={(event) => {
        event.preventDefault()
        leave()
      }}
    >
      <form ref={formRef} onSubmit={submit}>
        <header className="modal__header">
          <div className="modal__title-row">
            <h2 id="modal-title">{heading}</h2>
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
                  <span key={id} className="avatar" style={{ background: color, color: ink }} title={name}>
                    {initials(name)}
                  </span>
                ))}
              </div>
            </div>
          )}
          <button type="button" className="icon-button" aria-label="Close" onClick={leave}>
            <svg width="18" height="18" viewBox="0 0 24 24" aria-hidden>
              <path d="m6 6 12 12M6 18 18 6" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" />
            </svg>
          </button>
        </header>
        {problem && (
          <div className="modal__error modal__error--row" role="alert">
            <span>{problem}</span>
            {retry && (
              <button type="button" className="button button--subtle" disabled={isOpening} onClick={retry}>
                {retryLabel}
              </button>
            )}
          </div>
        )}
        {task && (
          <>
            <div className="modal__field">
              <span className="modal__label">Title</span>
              {editor && (
                <RichTextField
                  {...editor}
                  field="title"
                  placeholder="Short summary of the task"
                  autoFocus
                  ariaLabel="Title"
                  onSubmit={() => formRef.current?.requestSubmit()}
                />
              )}
              {!editor && (
                <div className="editor editor--single editor--loading">
                  {!problem && (
                    <p className="modal__status" role="status">
                      Opening task…
                    </p>
                  )}
                </div>
              )}
            </div>
            <div className="modal__field">
              <span className="modal__label">Description</span>
              {editor && (
                <RichTextField
                  {...editor}
                  field="description"
                  placeholder="Add notes, links, or a checklist…"
                  ariaLabel="Description"
                />
              )}
              {!editor && <div className="editor editor--loading" aria-hidden />}
            </div>
          </>
        )}
        {!task && (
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
              disabled={isBusy}
              onChange={(event) => choose({ status: STATUSES[event.target.selectedIndex] })}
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
              disabled={isBusy}
              onChange={(event) => choose({ priority: PRIORITIES[event.target.selectedIndex] })}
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
            disabled={isBusy}
            onChange={(event) => setEdited((prev) => ({ ...prev, assignee: event.target.value }))}
            onBlur={saveEdited}
            maxLength={LIMITS.assignee}
            placeholder="Unassigned"
          />
        </label>
        <label>
          Link
          <input
            name="url"
            value={displayUrl}
            disabled={isBusy}
            onChange={(event) => setEdited((prev) => ({ ...prev, url: event.target.value }))}
            onBlur={saveEdited}
            inputMode="url"
            maxLength={LIMITS.url}
            placeholder="https://..."
          />
        </label>
        <label>
          Tags
          <input
            name="tags"
            value={displayTagsText}
            disabled={isBusy}
            onChange={(event) => setEdited((prev) => ({ ...prev, tagsText: event.target.value }))}
            onBlur={saveEdited}
            placeholder="Design, Store"
          />
          <span className={hint}>
            Comma-separated, {tags.length}/{MAX_TAGS}
          </span>
        </label>
        {error && (
          <p className="modal__error" role="alert">
            {error}
          </p>
        )}
        <footer className="modal__footer">
          {task && (
            <button
              type="button"
              className="button button--ghost button--danger"
              disabled={isBusy}
              onClick={() => run(() => onDelete(task))}
            >
              Delete
            </button>
          )}
          {!task && (
            <button type="button" className="button button--ghost" onClick={leave}>
              Cancel
            </button>
          )}
          <button type="submit" className="button button--primary" disabled={isBusy}>
            {task && 'Done'}
            {!task && 'Create task'}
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
