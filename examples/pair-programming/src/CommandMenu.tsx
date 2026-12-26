export { CommandMenu }
export type { Actions }

import { Check, Code, Eye, EyeOff, Link2, ListChecks, Play, Plus, RotateCcw, Square, SunMoon } from 'lucide-react'
import { useMembers } from './hooks'
import { PROBLEMS, type Problem } from './problems'
import type { Session } from './session'
import { CommandDialog, CommandEmpty, CommandGroup, CommandInput, CommandItem, CommandList } from './ui/command'
import { Kbd } from './ui/kbd'

/** What a visitor can do here, from the buttons and from this menu. */
type Actions = {
  run: () => void
  stop: () => void
  openProblem: (problem: Problem) => void
  startOver: () => void
  follow: (id: string | undefined) => void
  invite: () => void
  switchTheme: () => void
  openAnotherRoom: () => void
  showSource: () => void
}

type Props = {
  session: Session
  problem: Problem
  isRunning: boolean
  followedId: string | undefined
  actions: Actions
  isOpen: boolean
  onOpenChange: (isOpen: boolean) => void
}

/** Everything the page can do, by name. */
function CommandMenu({ session, problem, isRunning, followedId, actions, isOpen, onOpenChange }: Props) {
  const others = useMembers(session).filter(({ id }) => id !== session.me.id)
  const after = (act: () => void) => () => {
    onOpenChange(false)
    act()
  }
  return (
    <CommandDialog title="Commands" open={isOpen} onOpenChange={onOpenChange}>
      <CommandInput placeholder="What do you want to do?" />
      <CommandList>
        <CommandEmpty>Nothing here has that name.</CommandEmpty>
        <CommandGroup heading="Code">
          {!isRunning && (
            <CommandItem onSelect={after(actions.run)}>
              <Play /> Run the tests <Kbd keys="Mod+Enter" className="ml-auto text-soft" />
            </CommandItem>
          )}
          {isRunning && (
            <CommandItem onSelect={after(actions.stop)}>
              <Square /> Stop the tests
            </CommandItem>
          )}
          <CommandItem onSelect={after(actions.startOver)}>
            <RotateCcw /> Put back the code this problem starts with
          </CommandItem>
        </CommandGroup>
        <CommandGroup heading="People">
          <CommandItem onSelect={after(actions.invite)}>
            <Link2 /> Invite someone, or change your name
          </CommandItem>
          {others.map(({ id, meta }) => (
            <CommandItem key={id} value={`Follow ${meta.name} ${id}`} onSelect={after(() => actions.follow(id))}>
              <Eye /> Follow {meta.name}
            </CommandItem>
          ))}
          {followedId && (
            <CommandItem onSelect={after(() => actions.follow(undefined))}>
              <EyeOff /> Stop following
            </CommandItem>
          )}
        </CommandGroup>
        <CommandGroup heading="Problems">
          {PROBLEMS.map((other) => (
            <CommandItem key={other.id} onSelect={after(() => actions.openProblem(other))}>
              <ListChecks /> {other.title}
              {other === problem && <Check className="ml-auto" aria-label="open now" />}
            </CommandItem>
          ))}
        </CommandGroup>
        <CommandGroup heading="Page">
          <CommandItem onSelect={after(actions.switchTheme)}>
            <SunMoon /> Switch between light and dark
          </CommandItem>
          <CommandItem onSelect={after(actions.openAnotherRoom)}>
            <Plus /> Open a new room
          </CommandItem>
          <CommandItem onSelect={after(actions.showSource)}>
            <Code /> Show the source code of this demo
          </CommandItem>
        </CommandGroup>
      </CommandList>
    </CommandDialog>
  )
}
