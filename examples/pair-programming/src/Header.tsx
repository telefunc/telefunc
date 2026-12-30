export { Header, SOURCE }

import { Check, ChevronDown, Command } from 'lucide-react'
import { useState } from 'react'
import { useCode, useMembers, useShared } from './hooks'
import { Avatar, Invite, People } from './People'
import { PROBLEMS, type Problem } from './problems'
import { countPassed } from './run'
import type { Session } from './session'
import { runsOf } from './shared'
import { Button } from './ui/button'
import { Kbd } from './ui/kbd'
import { Popover, PopoverContent, PopoverTrigger } from './ui/popover'

const SOURCE = 'https://github.com/telefunc/telefunc/tree/main/examples/pair-programming'

type Props = {
  session: Session
  problem: Problem
  lines: ReadonlyMap<string, number>
  /** Who runs the tests. */
  runnerId: string | undefined
  followedId: string | undefined
  onFollow: (id: string | undefined) => void
  onOpenProblem: (problem: Problem) => void
  isInviting: boolean
  onInvite: (isOpen: boolean) => void
  onOpenMenu: () => void
}

function Header({ session, problem, runnerId, followedId, isInviting, ...props }: Props) {
  const myself = useMembers(session).find(({ id }) => id === session.me.id)?.meta ?? session.me.meta
  return (
    <header className="flex h-12 shrink-0 items-center gap-2 px-3.5">
      <a
        href={SOURCE}
        target="_blank"
        rel="noopener"
        className="shrink-0 rounded-full"
        aria-label="The code of this demo, built with Telefunc"
      >
        <img src="/telefunc.svg" alt="" className="size-5.5" />
      </a>
      <ProblemMenu session={session} problem={problem} onOpen={props.onOpenProblem} />
      <div className="flex-1" />
      <People
        session={session}
        lines={props.lines}
        runnerId={runnerId}
        followedId={followedId}
        onFollow={props.onFollow}
      />
      <button
        className="rounded-md"
        aria-label={`You are ${myself.name}. Change your name`}
        onClick={() => props.onInvite(true)}
      >
        <Avatar member={myself} />
      </button>
      <Invite session={session} isOpen={isInviting} onOpenChange={props.onInvite} />
      <Button variant="ghost" size="small" onClick={props.onOpenMenu}>
        <Command /> <span className="sr-only">Commands</span> <Kbd keys="Mod+K" />
      </Button>
    </header>
  )
}

type ProblemMenuProps = { session: Session; problem: Problem; onOpen: (problem: Problem) => void }

function ProblemMenu({ session, problem, onOpen }: ProblemMenuProps) {
  const [isOpen, setIsOpen] = useState(false)
  function choose(other: Problem) {
    setIsOpen(false)
    onOpen(other)
  }
  return (
    <Popover open={isOpen} onOpenChange={setIsOpen}>
      <PopoverTrigger render={<Button variant="ghost" size="small" className="min-w-0 shrink text-ink" />}>
        <span className="truncate">{problem.title}</span>
        <span className="text-soft tabular-nums max-sm:sr-only">
          {PROBLEMS.indexOf(problem) + 1}/{PROBLEMS.length}
        </span>
        <ChevronDown className="text-soft" />
      </PopoverTrigger>
      <PopoverContent align="start" className="grid w-60 p-1.5" aria-label="Problems">
        {PROBLEMS.map((other) => (
          <ProblemItem
            key={other.id}
            session={session}
            problem={other}
            isOpen={other === problem}
            onOpen={() => choose(other)}
          />
        ))}
      </PopoverContent>
    </Popover>
  )
}

type ProblemItemProps = { session: Session; problem: Problem; isOpen: boolean; onOpen: () => void }

function ProblemItem({ session, problem, isOpen, onOpen }: ProblemItemProps) {
  const run = useShared(runsOf(session.progress), problem.id)
  const code = useCode(session, problem.id)
  const isSolved = run?.code === code && countPassed(run) === problem.tests.length
  return (
    <button
      className={
        'flex h-8 items-center justify-between rounded-lg px-2.5 text-left hover:bg-hover ' +
        'aria-current:font-semibold'
      }
      aria-current={isOpen}
      onClick={onOpen}
    >
      {problem.title}
      {isSolved && <Check className="size-4 text-pass" aria-label="solved" />}
    </button>
  )
}
