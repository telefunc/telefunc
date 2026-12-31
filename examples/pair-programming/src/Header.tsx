export { Header }

import { Check, ChevronDown } from 'lucide-react'
import { type RefObject } from 'react'
import { useCode, useMembers, useShared } from './hooks'
import { YourName } from './YourName'
import { RoomBar } from './RoomBar'
import { inviteLink } from './visitor'
import { PROBLEMS, type Problem } from './problems'
import { countPassed } from './run'
import type { Session } from './session'
import { runsOf } from './shared'
type Props = {
  session: Session
  problem: Problem
  lines: ReadonlyMap<string, number>
  /** Who runs the tests. */
  runnerId: string | undefined
  followedId: string | undefined
  onFollow: (id: string | undefined) => void
  onOpenProblem: (problem: Problem) => void
  share: RefObject<HTMLDialogElement | null>
}

function Header({ session, problem, runnerId, followedId, lines, onFollow, onOpenProblem, share }: Props) {
  const people = useMembers(session).map(({ id, meta, isConnected }) => {
    const member = { id, ...meta, away: isConnected === false }
    if (id === session.me.id) return { ...member, detail: 'You' }
    const line = lines.get(id)
    let detail = 'Follow'
    if (line) detail = `Follow · Line ${line}`
    if (id === runnerId) detail = 'Running tests'
    if (id === followedId) return { ...member, detail: 'Stop following', follow: () => onFollow(undefined) }
    return { ...member, detail, follow: () => onFollow(id) }
  })
  return (
    <RoomBar
      title={<ProblemMenu session={session} problem={problem} onOpen={onOpenProblem} />}
      people={people}
      panel={share}
      link={inviteLink(session.room.id)}
      access="Anyone with the link can edit here."
    >
      <YourName session={session} />
    </RoomBar>
  )
}

type ProblemMenuProps = { session: Session; problem: Problem; onOpen: (problem: Problem) => void }

function ProblemMenu({ session, problem, onOpen }: ProblemMenuProps) {
  return (
    <>
      <button className="problem-title min-w-0" popoverTarget="problems">
        <span className="truncate">{problem.title}</span>
        <span className="text-soft tabular-nums max-sm:sr-only">
          {PROBLEMS.indexOf(problem) + 1}/{PROBLEMS.length}
        </span>
        <ChevronDown className="text-soft" />
      </button>
      <div popover="auto" id="problems" className="room-menu" aria-label="Problems">
        {PROBLEMS.map((other) => (
          <ProblemItem
            key={other.id}
            session={session}
            problem={other}
            isOpen={other === problem}
            onOpen={() => onOpen(other)}
          />
        ))}
      </div>
    </>
  )
}

type ProblemItemProps = { session: Session; problem: Problem; isOpen: boolean; onOpen: () => void }

function ProblemItem({ session, problem, isOpen, onOpen }: ProblemItemProps) {
  const run = useShared(runsOf(session.progress), problem.id)
  const code = useCode(session, problem.id)
  const isSolved = run?.code === code && countPassed(run) === problem.tests.length
  return (
    <button popoverTarget="problems" popoverTargetAction="hide" aria-current={isOpen} onClick={onOpen}>
      {problem.title}
      {isSolved && <Check className="size-4 text-pass" aria-label="solved" />}
    </button>
  )
}
