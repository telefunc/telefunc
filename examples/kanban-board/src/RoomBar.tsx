export { RoomBar, Unavailable, Connection, switchTheme }

import { useRef, useState, type ReactNode } from 'react'

type Person = {
  id: string
  name: string
  color: string
  away?: boolean
  detail?: string
  follow?: () => void
  /** Only on the visitor's own row. */
  rename?: (name: string) => Promise<void>
}

type Props = {
  title: ReactNode
  /** What is wrong with the connection, right of the title. */
  status: ReactNode
  people: Person[]
  link: string
  access: string
}

function RoomBar({ title, status, people, link, access }: Props) {
  const panel = useRef<HTMLDialogElement>(null)
  const field = useRef<HTMLInputElement>(null)
  const [copied, setCopied] = useState(false)

  async function copy() {
    try {
      await navigator.clipboard.writeText(link)
      setCopied(true)
    } catch {
      field.current?.select()
      setCopied(document.execCommand('copy'))
    }
  }

  return (
    <header className="room-bar">
      <Logo size={26} />
      <div className="room-title">
        {title}
        {status}
      </div>
      <button
        disabled={people.length === 0}
        className="people-button"
        popoverTarget="people"
        aria-label="People here"
        title="People here"
      >
        {people.slice(0, 3).map((person) => (
          <Face key={person.id} person={person} />
        ))}
        {people.length > 3 && <span>+{people.length - 3}</span>}
      </button>
      <div id="people" className="room-menu" popover="auto">
        <strong>People here</strong>
        {people.map((person) => (
          <PersonRow key={person.id} person={person} />
        ))}
      </div>
      <button className="room-action" onClick={() => panel.current?.showModal()}>
        <svg viewBox="0 0 24 24" aria-hidden>
          <path d="M10 13a5 5 0 0 0 7.5.5l3-3a5 5 0 0 0-7-7L12 5M14 11a5 5 0 0 0-7.5-.5l-3 3a5 5 0 0 0 7 7L12 19" />
        </svg>
        Share
      </button>
      <button className="room-theme" title="Switch theme" aria-label="Switch theme" onClick={switchTheme}>
        <svg viewBox="0 0 24 24" aria-hidden>
          <path d="M21 13A9 9 0 1 1 11 3a7 7 0 0 0 10 10Z" />
          <g>
            <circle cx="12" cy="12" r="4" />
            <path d="M12 2v2m0 16v2M2 12h2m16 0h2M5 5l1.5 1.5m11 11L19 19M5 19l1.5-1.5m11-11L19 5" />
          </g>
        </svg>
      </button>
      <dialog className="room-dialog" ref={panel} aria-labelledby="share-title" onClose={() => setCopied(false)}>
        <button aria-label="Close" onClick={() => panel.current?.close()}>
          <svg viewBox="0 0 24 24" aria-hidden>
            <path d="m6 6 12 12M6 18 18 6" />
          </svg>
        </button>
        <h2 id="share-title">Share</h2>
        <label htmlFor="room-link">{access}</label>
        <div>
          <input id="room-link" ref={field} readOnly value={link} onFocus={(event) => event.target.select()} />
          <button className="room-action" onClick={copy} aria-live="polite">
            {copied && 'Copied'}
            {copied === false && 'Copy'}
          </button>
        </div>
        <a href={link} target="_blank" rel="noreferrer">
          Open in a new tab ↗
        </a>
      </dialog>
    </header>
  )
}

function PersonRow({ person }: { person: Person }) {
  const { name, rename } = person
  const detail = (
    <small>
      {person.away && 'Offline'}
      {person.away !== true && person.detail}
    </small>
  )
  if (rename) {
    return (
      <div className="room-person">
        <Face person={person} />
        <NameField key={name} name={name} rename={rename} />
        {detail}
      </div>
    )
  }
  return (
    <button
      className="room-person"
      disabled={person.follow === undefined}
      onClick={(event) => {
        event.currentTarget.parentElement?.hidePopover()
        person.follow?.()
      }}
    >
      <Face person={person} />
      <span>{name}</span>
      {detail}
    </button>
  )
}

function NameField({ name, rename }: { name: string; rename: (name: string) => Promise<void> }) {
  async function save(field: HTMLInputElement) {
    const wanted = field.value.trim()
    field.value = wanted || name
    if (field.value === name) return
    try {
      await rename(wanted)
    } catch {
      field.value = name
    }
  }
  return (
    <input
      aria-label="Your name"
      defaultValue={name}
      maxLength={24}
      autoComplete="off"
      onBlur={(event) => void save(event.currentTarget)}
      onKeyDown={(event) => {
        if (event.key === 'Escape') event.currentTarget.value = name
        if (event.key === 'Enter') event.currentTarget.blur()
      }}
    />
  )
}

function Logo({ size }: { size: number }) {
  return (
    <a className="room-logo" href="https://telefunc.com" aria-label="Telefunc">
      <img src="/telefunc.svg" width={size} height={size} alt="" />
    </a>
  )
}

function Face({ person }: { person: Person }) {
  return (
    <span className="room-face" style={{ backgroundColor: person.color }} data-away={person.away} title={person.name}>
      {person.name.slice(0, 1).toUpperCase()}
    </span>
  )
}

function switchTheme() {
  const root = document.documentElement
  let next = 'dark'
  const prefersDark = matchMedia('(prefers-color-scheme: dark)').matches
  if (root.dataset.theme === 'dark' || (root.dataset.theme === undefined && prefersDark)) next = 'light'
  root.dataset.theme = next
  try {
    localStorage.setItem('theme', next)
  } catch {}
}

type ConnectionProps = { message?: string; retry?: () => void; busy?: boolean }

function Connection({ message, retry, busy }: ConnectionProps) {
  return (
    <div className="room-notice" role="status">
      <span>{message ?? 'Reconnecting…'}</span>
      {retry && (
        <button className="room-action" onClick={retry} disabled={busy}>
          Reconnect
        </button>
      )}
    </div>
  )
}

function Unavailable({ message, start, retry, busy }: ConnectionProps & { start: () => void }) {
  return (
    <main className="room-error" role="alert">
      <Logo size={36} />
      <h1>{message ?? 'This link is incomplete.'}</h1>
      <div>
        <button className="room-action" onClick={start}>
          New board
        </button>
        {retry && (
          <button onClick={retry} disabled={busy}>
            Try again
          </button>
        )}
      </div>
    </main>
  )
}
