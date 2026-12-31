export { TaskCard }

import { PRIORITY_LABELS, guestColors, initials, linkHost, type Peer, type Task } from './board'

/** A task as the board shows it; `compact` for a remote participant's drag ghost. */
function TaskCard({
  task,
  compact,
  editors,
  onEdit,
  onDelete,
}: {
  task: Task
  compact?: boolean
  editors?: readonly Peer[]
  onEdit?: () => void
  onDelete?: () => void
}) {
  const host = task.url ? linkHost(task.url) : ''
  return (
    <>
      <div className="card__top">
        {task.url && !compact ? (
          <a
            className="card__code card__code--link"
            href={task.url}
            target="_blank"
            rel="noopener noreferrer"
            title={host === 'Link' ? `Open ${task.code}` : `Open ${task.code} on ${host}`}
            onPointerDown={(event) => event.stopPropagation()}
            onClick={(event) => event.stopPropagation()}
          >
            {task.code}
            <svg width="10" height="10" viewBox="0 0 12 12" fill="none" aria-hidden>
              <path
                d="M4 2.5h5.5V8M9.5 2.5L2.5 9.5"
                stroke="currentColor"
                strokeWidth="1.35"
                strokeLinecap="round"
                strokeLinejoin="round"
              />
            </svg>
          </a>
        ) : (
          <span className="card__code">{task.code}</span>
        )}
        <div className="card__top-end">
          {!compact && editors && editors.length > 0 && (
            <div className="card__editors" aria-label={`Editing: ${editors.map((e) => e.name).join(', ')}`}>
              {editors.slice(0, 3).map(({ id, name, color, ink }) => (
                <span
                  key={id}
                  className="card__editor"
                  style={{ background: color, color: ink }}
                  title={`${name} is editing`}
                >
                  {initials(name)}
                </span>
              ))}
            </div>
          )}
          <span className={`priority priority--${task.priority}`}>{PRIORITY_LABELS[task.priority]}</span>
        </div>
      </div>
      {onEdit && onDelete && (
        // Stop pointer-down propagation so hover action buttons do not trigger card drag or edit.
        <div className="card__actions" onPointerDown={(event) => event.stopPropagation()}>
          <button
            type="button"
            className="icon-button"
            aria-label={`Edit ${task.code}`}
            onClick={(event) => {
              event.stopPropagation()
              onEdit()
            }}
          >
            <svg width="13" height="13" viewBox="0 0 16 16" aria-hidden>
              <path d="M11 2.5l2.5 2.5L5.5 13H3v-2.5z" fill="none" stroke="currentColor" strokeWidth="1.4" />
            </svg>
          </button>
          <button
            type="button"
            className="icon-button"
            aria-label={`Delete ${task.code}`}
            onClick={(event) => {
              event.stopPropagation()
              onDelete()
            }}
          >
            <svg width="13" height="13" viewBox="0 0 16 16" aria-hidden>
              <path d="M4 4l8 8M12 4l-8 8" stroke="currentColor" strokeWidth="1.4" />
            </svg>
          </button>
        </div>
      )}
      <div className="card__title">{task.title}</div>
      {!compact && (
        <>
          {task.description && <p className="card__description">{task.description}</p>}
          <div className="card__footer">
            <div className="card__tags">
              {task.tags.map((tag) => (
                <span key={tag} className="tag" data-tag={tag}>
                  {tag}
                </span>
              ))}
            </div>
            <span className="assignee">
              <span className="assignee__initials" style={{ background: guestColors(task.assignee).color }}>
                {task.assignee[0] ?? '–'}
              </span>
              {task.assignee || 'Unassigned'}
            </span>
          </div>
        </>
      )}
    </>
  )
}
