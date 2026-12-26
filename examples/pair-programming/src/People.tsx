export { People, Invite, Avatar }

import { useRef, useState, type FormEvent } from 'react'
import { Check, Link2 } from 'lucide-react'
import { AnimatePresence, m } from 'motion/react'
import { useCaretLine, useMembers } from './hooks'
import { LIMITS } from './limits'
import type { Member } from './member'
import type { Session } from './session'
import { Button } from './ui/button'
import { Popover, PopoverContent, PopoverTitle, PopoverTrigger } from './ui/popover'
import { Tooltip } from './ui/tooltip'
import { copy, inviteLink, rememberName } from './visitor'

type Props = {
  session: Session
  problemId: string
  /** Who runs the tests. */
  runnerId: string | undefined
  followedId: string | undefined
  onFollow: (id: string | undefined) => void
}

/** Everyone in the room, with what they are doing. Press someone to keep their caret in view. */
function People({ session, problemId, runnerId, followedId, onFollow }: Props) {
  const members = useMembers(session)
  const others = members.filter(({ id }) => id !== session.me.id)
  return (
    <ul className="flex items-center gap-1.5 max-sm:gap-0 max-sm:-space-x-2" aria-label="Others in this room">
      <AnimatePresence initial={false}>
        {others.map(({ id, meta, isConnected }) => (
          <m.li
            key={id}
            initial={{ opacity: 0, scale: 0.6 }}
            animate={{ opacity: 1, scale: 1 }}
            exit={{ opacity: 0, scale: 0.6 }}
          >
            <Person
              session={session}
              member={meta}
              problemId={problemId}
              isAway={!isConnected}
              isRunning={id === runnerId}
              isFollowed={id === followedId}
              onFollow={() => onFollow(id)}
              onUnfollow={() => onFollow(undefined)}
            />
          </m.li>
        ))}
      </AnimatePresence>
    </ul>
  )
}

type PersonProps = {
  session: Session
  member: Member
  problemId: string
  isAway: boolean
  isRunning: boolean
  isFollowed: boolean
  onFollow: () => void
  onUnfollow: () => void
}

function Person({ session, member, problemId, isAway, isRunning, isFollowed, ...props }: PersonProps) {
  const line = useCaretLine(session, member, problemId)
  function doing(): string {
    if (isAway) return 'lost the connection'
    if (isRunning) return 'runs the tests'
    if (line === undefined) return 'is here'
    return `is on line ${line}`
  }
  function toggle() {
    if (isFollowed) props.onUnfollow()
    else props.onFollow()
  }
  return (
    <Tooltip
      text={
        <>
          {member.name} {doing()}
          <span className="opacity-60">
            {isFollowed && 'Press to stop following'}
            {!isFollowed && 'Press to follow'}
          </span>
        </>
      }
    >
      <button
        className="block rounded-md data-away:opacity-45"
        aria-label={`Follow ${member.name}, who ${doing()}`}
        aria-pressed={isFollowed}
        data-away={isAway || undefined}
        onClick={toggle}
      >
        <Avatar member={member} />
      </button>
    </Tooltip>
  )
}

/** The letter and the color that someone's caret has too. */
function Avatar({ member: { name, color } }: { member: Member }) {
  return (
    <span
      className="grid size-6.5 place-items-center rounded-md text-xs font-semibold text-white"
      style={{ backgroundColor: color }}
      aria-hidden="true"
    >
      {name.slice(0, 1).toUpperCase()}
    </span>
  )
}

type InviteProps = { session: Session; isOpen: boolean; onOpenChange: (isOpen: boolean) => void }

/** Your name as the others see it, and the link that lets them in. */
function Invite({ session: { me, room, doc }, isOpen, onOpenChange }: InviteProps) {
  const link = useRef<HTMLInputElement>(null)
  const [notice, setNotice] = useState('')

  async function copyLink() {
    if (link.current && (await copy(link.current))) setNotice('Copied. Send it to someone.')
  }
  async function rename(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const name = String(new FormData(event.currentTarget).get('name')).trim()
    if (name === '' || name === me.meta.name) return
    try {
      await me.updateMeta({ name })
    } catch {
      return setNotice('Someone here has this name, or it has characters nobody can read.')
    }
    setNotice('Everyone sees your new name.')
    rememberName(me.meta.name)
    // y-codemirror.next draws a new name only on a new caret, so this one goes until you write again.
    me.awareness(doc).setLocalState({ user: me.meta, cursor: null })
  }
  function change(open: boolean) {
    setNotice('')
    onOpenChange(open)
  }

  const field = 'h-8 min-w-0 flex-1 rounded-lg border border-line bg-surface px-2.5'
  return (
    <Popover open={isOpen} onOpenChange={change}>
      <PopoverTrigger render={<Button variant="outline" size="small" />}>
        <Link2 /> <span className="max-sm:sr-only">Invite</span>
      </PopoverTrigger>
      <PopoverContent align="end" className="grid gap-2">
        <PopoverTitle>Anyone with this link can edit with you</PopoverTitle>
        <div className="flex gap-1.5">
          <input
            className={field}
            ref={link}
            value={inviteLink(room.id)}
            aria-label="Link to this room"
            readOnly
            onFocus={({ target }) => target.select()}
          />
          <Button variant="solid" onClick={copyLink}>
            Copy
          </Button>
        </div>
        <form className="flex gap-1.5" autoComplete="off" onSubmit={rename}>
          <input
            className={field}
            name="name"
            aria-label="Your name"
            defaultValue={me.meta.name}
            maxLength={LIMITS.nameLength}
          />
          <Button type="submit">Rename</Button>
        </form>
        <p className="flex min-h-5 items-center gap-1.5 text-xs text-soft" role="status">
          {notice.startsWith('Copied') && <Check className="size-3.5 text-pass" />}
          {notice}
        </p>
      </PopoverContent>
    </Popover>
  )
}
