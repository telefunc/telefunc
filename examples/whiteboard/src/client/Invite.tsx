export { Invite }

import { LiveCollaborationTrigger } from '@excalidraw/excalidraw'
import { useRef, useState, type FormEvent } from 'react'
import { LIMITS, NAME_PATTERN } from '../limits'
import { remember } from './memory'
import type { Session } from './useSession'

/** The link of this board, and the name others see. Whoever opens the link draws along. */
function Invite({ session }: { session: Session }) {
  const panel = useRef<HTMLDivElement>(null)
  return (
    <>
      <LiveCollaborationTrigger aria-label="Share" isCollaborating onSelect={() => panel.current?.showPopover()} />
      <div id="invite" className="Island" popover="auto" ref={panel}>
        <BoardLink boardId={session.boardId} />
        <YourName me={session.me} />
      </div>
    </>
  )
}

function BoardLink({ boardId }: { boardId: string }) {
  const [label, setLabel] = useState('Copy')
  const field = useRef<HTMLInputElement>(null)
  const link = `${location.origin}${location.pathname}?board=${boardId}`

  async function copy() {
    field.current?.select()
    try {
      await navigator.clipboard.writeText(link)
    } catch {
      // A page that embeds this one can forbid the clipboard. The link is selected, to copy it by hand.
      if (!document.execCommand('copy')) return
    }
    setLabel('Copied')
    setTimeout(() => setLabel('Copy'), 2000)
  }

  return (
    <>
      <label htmlFor="link">Anyone with this link can draw here</label>
      <div className="field">
        <input id="link" ref={field} readOnly value={link} onFocus={(event) => event.target.select()} />
        <button type="button" className="primary" onClick={copy}>
          {label}
        </button>
      </div>
      <a href={link} target="_blank" rel="noreferrer">
        Open it in a second tab
      </a>
    </>
  )
}

function YourName({ me }: { me: Session['me'] }) {
  const [name, setName] = useState(me.meta.name)

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    event.currentTarget.closest<HTMLElement>('[popover]')?.hidePopover()
    await me.updateMeta({ name: name.trim() })
    remember('name', name.trim())
  }

  return (
    <form onSubmit={save}>
      <label htmlFor="name">Your name</label>
      <div className="field">
        <input
          id="name"
          value={name}
          maxLength={LIMITS.name}
          required
          pattern={NAME_PATTERN}
          title="Letters, digits and signs"
          autoComplete="nickname"
          onChange={(event) => setName(event.target.value)}
        />
        <button type="submit" className="primary">
          Save
        </button>
      </div>
    </form>
  )
}
