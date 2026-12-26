export { Tests, RunBar }

import { Check, Dot, Play, Square, X } from 'lucide-react'
import { m } from 'motion/react'
import type { Problem, Test } from './problems'
import { isSolved } from './run'
import type { Run } from './shared'
import { Button } from './ui/button'
import { Kbd } from './ui/kbd'

type TestsProps = { problem: Problem; run: Run | undefined; isRunning: boolean }

/** The problem, and each of its tests with what the last run returned. */
function Tests({ problem, run, isRunning }: TestsProps) {
  return (
    <div className="px-4 py-3.5">
      <h1 className="text-[15px] font-semibold">{problem.title}</h1>
      <p className="mt-1 leading-relaxed text-pretty text-soft">{problem.task}</p>
      <ol className="mt-4 grid gap-1.5" aria-label="Tests">
        {problem.tests.map((test, index) => (
          <TestRow
            key={test.call}
            test={test}
            result={run?.results[index]}
            isCurrent={isRunning && index === run?.results.length}
          />
        ))}
      </ol>
    </div>
  )
}

type TestRowProps = { test: Test; result: Run['results'][number] | undefined; isCurrent: boolean }

function TestRow({ test, result, isCurrent }: TestRowProps) {
  const { Icon, color, label } = outcomeOf(result)
  return (
    <li
      className="rounded-lg border border-line px-3 py-2 data-failed:border-fail/35 data-failed:bg-fail/5"
      data-failed={result?.passed === false || undefined}
      aria-current={isCurrent}
    >
      <div className="flex items-start gap-2 font-mono text-xs/5">
        <m.span
          key={label}
          className={`mt-0.5 ${color}`}
          initial={{ scale: 0.3, opacity: 0 }}
          animate={{ scale: 1, opacity: 1 }}
          transition={{ type: 'spring', stiffness: 500, damping: 22 }}
        >
          <Icon className="size-4" strokeWidth={2.5} aria-hidden="true" />
        </m.span>
        <code className="min-w-0 flex-1 wrap-anywhere">
          {test.call.replace('await ', '')}
          <span className="sr-only">, {label}</span>
          {result?.passed !== false && <span className="text-soft"> → {test.expected}</span>}
        </code>
      </div>
      {result?.passed === false && (
        <dl className="mt-1 grid grid-cols-[auto_1fr] gap-x-3 pl-6 font-mono text-xs/5 wrap-anywhere">
          <dt className="font-sans text-soft">Expected</dt>
          <dd>{test.expected}</dd>
          <dt className="font-sans text-soft">Got</dt>
          <dd className="text-fail">{result.text}</dd>
        </dl>
      )}
    </li>
  )
}

function outcomeOf(result: Run['results'][number] | undefined) {
  if (!result) return { Icon: Dot, color: 'text-soft', label: 'not run' }
  if (result.passed) return { Icon: Check, color: 'text-pass', label: 'passes' }
  return { Icon: X, color: 'text-fail', label: 'fails' }
}

type RunBarProps = {
  problem: Problem
  run: Run | undefined
  isRunning: boolean
  /** The code has changed since the last run. */
  isOutdated: boolean
  isConnected: boolean
  onRun: () => void
  onStop: () => void
  onNext: () => void
}

/** How the last run went, and the button for the next one. */
function RunBar({ problem, run, isRunning, isOutdated, isConnected, onRun, onStop, onNext }: RunBarProps) {
  const isDone = isSolved(problem, run) && !isOutdated
  const passed = run?.results.filter((result) => result.passed).length ?? 0
  return (
    <section className="shrink-0 border-t border-line" aria-label="Run">
      <div className="h-0.5" aria-hidden="true">
        <m.div
          className="h-full origin-left bg-pass"
          initial={false}
          animate={{ scaleX: passed / problem.tests.length }}
          transition={{ type: 'spring', stiffness: 220, damping: 30 }}
        />
      </div>
      <div className="flex items-center gap-2 px-4 py-2.5">
        <div className="min-w-0 flex-1" role="status">
          <strong className="block truncate font-semibold data-done:text-pass" data-done={isDone || undefined}>
            {headline(problem, run, isRunning)}
          </strong>
          <span className="block truncate text-xs text-soft">{detail(run, isRunning, isOutdated)}</span>
        </div>
        {isDone && <Button onClick={onNext}>Next problem</Button>}
        {isRunning && (
          <Button onClick={onStop} disabled={!isConnected}>
            <Square /> Stop
          </Button>
        )}
        {!isRunning && (
          <Button variant="solid" onClick={onRun} disabled={!isConnected}>
            <Play /> Run <Kbd keys="Mod+Enter" className="opacity-80" />
          </Button>
        )}
      </div>
    </section>
  )
}

function headline({ tests }: Problem, run: Run | undefined, isRunning: boolean): string {
  if (!run) return 'Not run yet'
  if (isRunning) return 'Running'
  if (run.status === 'failed') return "The code doesn't run"
  if (run.status !== 'finished') return 'Stopped'
  const passed = run.results.filter((result) => result.passed).length
  if (passed === tests.length) return `All ${passed} tests pass`
  return `${passed} of ${tests.length} tests pass`
}

function detail(run: Run | undefined, isRunning: boolean, isOutdated: boolean): string {
  if (!run) return 'Read the code first: others may have changed it'
  if (isRunning) return `Started by ${run.by.name}`
  if (run.status === 'running') return `${run.by.name} left before it ended`
  if (isOutdated) return 'The code has changed since'
  if (run.status === 'stopped') return run.note
  return `Run by ${run.by.name}`
}
