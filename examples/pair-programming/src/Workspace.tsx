export { Workspace }

import { lazy, Suspense, useCallback, useEffect, useRef, useState } from 'react'
import { toast } from 'sonner'
import type { Actions } from './CommandMenu'
import type { Diagnostic } from './Editor'
import { Header, SOURCE } from './Header'
import { useCode, useIsClosed, useIsConnected, useLines, useMembers, useShared } from './hooks'
import { Diagnostics, Output } from './Output'
import { PROBLEMS, problemOf, type Problem } from './problems'
import { runStarter, runTests } from './run'
import { openAnotherRoom, type Session } from './session'
import { codeOf, openedOf, runsOf } from './shared'
import { RunBar, Tests } from './Tests'
import { Button } from './ui/button'
import { ResizableHandle, ResizablePanel, ResizablePanelGroup } from './ui/resizable'
import { Tabs, TabsContent, TabsList, TabsTrigger } from './ui/tabs'
import { switchTheme, useIsNarrow } from './window'

const CARD = 'relative flex h-full min-h-0 flex-col overflow-hidden rounded-xl border border-line bg-surface'

// Loads while the room opens
const editorModule = import('./Editor')
const Editor = lazy(async () => ({ default: (await editorModule).Editor }))
const CommandMenu = lazy(async () => ({ default: (await import('./CommandMenu')).CommandMenu }))

type Props = {
  session: Session
  /** Why the page couldn't join the room again. */
  refusal: string | undefined
  isOpening: boolean
  onReconnect: () => void
}

/** The page once it's in a room. */
function Workspace({ session, refusal, isOpening, onReconnect }: Props) {
  const { doc, progress, me } = session
  const members = useMembers(session)
  const isConnected = useIsConnected(session)
  const isNarrow = useIsNarrow()
  const opened = useShared(openedOf(progress), 'last')
  const problem = problemOf(opened?.problemId)
  const run = useShared(runsOf(progress), problem.id)
  const code = useCode(session, problem.id)
  const isRunning = run?.status === 'running' && members.some(({ id }) => id === run.by.id)

  const [followedId, setFollowedId] = useState<string>()
  const leader = members.find(({ id }) => id === followedId)
  const lines = useLines(session, problem.id)
  const [diagnostics, setDiagnostics] = useState<Diagnostic[]>([])
  const [target, setTarget] = useState<{ index: number }>()
  const [isInviting, setIsInviting] = useState(false)
  const [isMenuOpen, setIsMenuOpen] = useState(false)
  const openMenu = useCallback(() => setIsMenuOpen(true), [])
  useNews(session)
  useShortcut('k', openMenu)

  // Nobody starts with an empty list of tests: the page that opened the problem runs them once
  const isOpener = !opened || opened.by.id === me.id
  useEffect(() => {
    if (isOpener) void runStarter(session, problem).catch(() => {})
  }, [session, problem, isOpener])

  const actions: Actions = {
    run: () => {
      if (isConnected && !isRunning) void runTests(session, problem).catch(() => {})
    },
    stop: () => void session.stopRun(problem.id).catch(() => {}),
    openProblem: ({ id }) => void session.openProblem(id).catch(() => {}),
    startOver: () => {
      const text = codeOf(doc, problem.id)
      doc.transact(() => {
        text.delete(0, text.length)
        text.insert(0, problem.starter)
      })
    },
    follow: setFollowedId,
    invite: () => setIsInviting(true),
    switchTheme,
    openAnotherRoom,
    showSource: () => void open(SOURCE, '_blank', 'noopener'),
  }

  const editor = (
    <section className={CARD} aria-label="Code">
      <Suspense>
        <Editor
          session={session}
          problem={problem}
          leaderLine={leader && lines.get(leader.id)}
          target={target}
          onRun={actions.run}
          onMove={() => setFollowedId(undefined)}
          onDiagnostics={setDiagnostics}
        />
      </Suspense>
      {leader && <Following name={leader.meta.name} color={leader.meta.color} />}
    </section>
  )
  const tests = <Tests problem={problem} run={run} isRunning={isRunning} />
  const runBar = (
    <RunBar
      problem={problem}
      run={run}
      isRunning={isRunning}
      isOutdated={run !== undefined && run.code !== code}
      isConnected={isConnected}
      onRun={actions.run}
      onStop={actions.stop}
      onNext={() => actions.openProblem(PROBLEMS[(PROBLEMS.indexOf(problem) + 1) % PROBLEMS.length])}
    />
  )
  const errorCount = diagnostics.length
  const outputTabs = (
    <>
      <TabsTrigger value="output">Output</TabsTrigger>
      <TabsTrigger value="types">
        TypeScript
        {errorCount > 0 && <span className="rounded-sm bg-fail/12 px-1 text-fail">{errorCount}</span>}
      </TabsTrigger>
    </>
  )
  const outputPanels = (
    <>
      <TabsContent value="output">
        <Output problem={problem} run={run} />
      </TabsContent>
      <TabsContent value="types">
        <Diagnostics diagnostics={diagnostics} code={code} onOpen={(index) => setTarget({ index })} />
      </TabsContent>
    </>
  )

  return (
    <div className="flex h-dvh flex-col">
      <Header
        session={session}
        problem={problem}
        runnerId={(isRunning && run.by.id) || undefined}
        followedId={followedId}
        onFollow={setFollowedId}
        onOpenProblem={actions.openProblem}
        isInviting={isInviting}
        onInvite={setIsInviting}
        onOpenMenu={openMenu}
      />
      <main className="min-h-0 flex-1 px-2">
        {!isNarrow && (
          <ResizablePanelGroup>
            <ResizablePanel minSize="35%">
              <ResizablePanelGroup orientation="vertical">
                <ResizablePanel minSize="30%">{editor}</ResizablePanel>
                <ResizableHandle aria-label="Height of the output" />
                <ResizablePanel defaultSize="26%" minSize="80px">
                  <Tabs defaultValue="output" className={CARD}>
                    <TabsList>{outputTabs}</TabsList>
                    {outputPanels}
                  </Tabs>
                </ResizablePanel>
              </ResizablePanelGroup>
            </ResizablePanel>
            <ResizableHandle aria-label="Width of the tests" />
            <ResizablePanel defaultSize="360px" minSize="280px" maxSize="55%">
              <section className={CARD} aria-label="Problem">
                <div className="min-h-0 flex-1 overflow-auto" tabIndex={0} role="group" aria-label="Tests">
                  {tests}
                </div>
                {runBar}
              </section>
            </ResizablePanel>
          </ResizablePanelGroup>
        )}
        {isNarrow && (
          <ResizablePanelGroup orientation="vertical">
            <ResizablePanel minSize="25%">{editor}</ResizablePanel>
            <ResizableHandle aria-label="Height of the tests" />
            <ResizablePanel defaultSize="52%" minSize="25%">
              <Tabs defaultValue="tests" className={CARD}>
                <TabsList>
                  <TabsTrigger value="tests">Tests</TabsTrigger>
                  {outputTabs}
                </TabsList>
                <TabsContent value="tests">{tests}</TabsContent>
                {outputPanels}
                {runBar}
              </Tabs>
            </ResizablePanel>
          </ResizablePanelGroup>
        )}
      </main>
      <StatusLine
        session={session}
        problem={problem}
        refusal={refusal}
        isOpening={isOpening}
        onReconnect={onReconnect}
      />
      {isMenuOpen && (
        <Suspense>
          <CommandMenu
            session={session}
            problem={problem}
            isRunning={isRunning}
            followedId={followedId}
            actions={actions}
            isOpen
            onOpenChange={setIsMenuOpen}
          />
        </Suspense>
      )}
    </div>
  )
}

function Following({ name, color }: { name: string; color: string }) {
  return (
    <div className="pointer-events-none absolute inset-0 rounded-[11px] border-2" style={{ borderColor: color }}>
      <p
        className="absolute top-0 right-4 rounded-b-md px-2 py-0.5 text-xs font-medium text-white"
        style={{ backgroundColor: color }}
      >
        Following {name}
      </p>
    </div>
  )
}

function StatusLine({ session, problem, refusal, isOpening, onReconnect }: Props & { problem: Problem }) {
  const isConnected = useIsConnected(session)
  const isClosed = useIsClosed(session)
  const line = useLines(session, problem.id).get(session.me.id)
  const count = useMembers(session).length
  return (
    <footer className="flex min-h-7 shrink-0 items-center gap-3 px-4 text-xs text-soft">
      <p role="status">
        {isClosed && (refusal ?? 'The connection was lost. What you write is sent once you reconnect.')}
        {!isClosed && !isConnected && 'Reconnecting. You can keep writing.'}
        {isConnected && count === 1 && 'Only you are here. Everything you write is saved.'}
        {isConnected && count > 1 && `${count} people are here. Everything you write is saved.`}
      </p>
      {isClosed && (
        <Button variant="solid" size="small" className="my-1" onClick={onReconnect} disabled={isOpening}>
          Reconnect
        </Button>
      )}
      {line && <p className="ml-auto tabular-nums">Line {line}</p>}
    </footer>
  )
}

/** Tells for a moment what someone else did that changes this page. */
function useNews({ doc, progress, me, room }: Session): void {
  const opened = useShared(openedOf(progress), 'last')
  const atStart = useRef(opened)
  useEffect(() => {
    if (!opened || opened === atStart.current || opened.by.id === me.id) return
    toast(`${opened.by.name} opened “${problemOf(opened.problemId).title}”`)
  }, [opened, me])
  useEffect(() => {
    // The server refuses edits only once the room is full of them
    const notice = 'Your last change was undone: this room has no space for more. You can open a new one.'
    return doc.onError(() => toast(notice, { id: 'no-space' }))
  }, [doc])
  useEffect(() => {
    const stops = [
      room.onJoin(({ id, meta }) => id !== me.id && toast(`${meta.name} joined`)),
      room.onLeave(({ id, meta }) => id !== me.id && toast(`${meta.name} left`)),
    ]
    return () => stops.forEach((stop) => stop())
  }, [room, me])
}

/** Calls `act` on Ctrl or ⌘ with `key`. */
function useShortcut(key: string, act: () => void): void {
  useEffect(() => {
    function onKeyDown(event: KeyboardEvent) {
      if (event.key !== key || !(event.metaKey || event.ctrlKey)) return
      event.preventDefault()
      act()
    }
    addEventListener('keydown', onKeyDown)
    return () => removeEventListener('keydown', onKeyDown)
  }, [key, act])
}
