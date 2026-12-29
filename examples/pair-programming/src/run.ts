export { runTests, runStarter, isSolved }

import { LIMITS } from './limits'
import type { Problem } from './problems'
import type { SandboxEvent } from './sandbox/runCode'
import type { Session } from './session'
import type { Report } from './checks'
import { codeOf, runsOf, type Run } from './shared'

const REPORT_EVERY_MS = 100

/** Runs the tests on the code this page shows. Only a press on Run may do so: others wrote that code too. */
function runTests(session: Session, problem: Problem): Promise<void> {
  return run(session, problem, codeOf(session.doc, problem.id).toString())
}

/** Runs the tests on a problem's own code, for as long as nobody has changed or run it. */
async function runStarter(session: Session, problem: Problem): Promise<void> {
  const { id, starter } = problem
  const isUntouched = codeOf(session.doc, id).toString() === starter
  if (isUntouched && !runsOf(session.progress).has(id)) await run(session, problem, starter)
}

async function run(session: Session, problem: Problem, code: string): Promise<void> {
  const startedAt = await session.startRun(problem.id, code)
  if (startedAt) await runInSandbox(session, { problem, code, startedAt })
}

type Started = { problem: Problem; code: string; startedAt: number }

/** Runs the tests in this page's sandbox, and reports how it goes until they end or someone stops them. */
async function runInSandbox(session: Session, { problem, code, startedAt }: Started): Promise<void> {
  const runs = runsOf(session.progress)
  let report: Report = { status: 'running', note: '', results: [], logs: [] }
  let reporting: ReturnType<typeof setTimeout> | undefined
  let timeLimit: ReturnType<typeof setTimeout> | undefined
  let stopSandbox = () => {}
  let isOver = false

  function send() {
    reporting = undefined
    void session.reportRun(problem.id, startedAt, report).catch(() => {})
  }
  function update(change: Partial<Report>) {
    report = { ...report, ...change }
    reporting ??= setTimeout(send, REPORT_EVERY_MS)
  }
  function end(status: Report['status'], note = '') {
    report = { ...report, status, note }
    cleanUp()
    send()
  }
  function onEvent(event: SandboxEvent) {
    if (event.type === 'end') return end('finished')
    const text = event.text.slice(0, LIMITS.lineLength)
    if (event.type === 'crash') return end('failed', text)
    if (event.type === 'log') update({ logs: [...report.logs, { test: report.results.length, text }] })
    if (event.type === 'result') update({ results: [...report.results, { passed: event.passed, text }] })
    const lineCount = report.logs.length + report.results.length
    if (lineCount >= LIMITS.outputLines) end('stopped', 'It printed too much')
  }
  // Someone stopped this run, or started another one.
  function onShared() {
    const shared = runs.get(problem.id)
    if (shared?.status !== 'running' || shared.startedAt !== startedAt) cleanUp()
  }
  function cleanUp() {
    isOver = true
    clearTimeout(timeLimit)
    clearTimeout(reporting)
    runs.unobserve(onShared)
    stopSandbox()
  }

  runs.observe(onShared)
  try {
    const { runCode } = await import('./sandbox/runCode')
    // Someone stopped it while the sandbox loaded
    if (isOver) return
    timeLimit = setTimeout(() => {
      end('stopped', `It took over ${LIMITS.runSeconds} seconds. Is there an endless loop?`)
    }, LIMITS.runSeconds * 1000)
    stopSandbox = runCode(code, problem.tests, onEvent)
  } catch (error) {
    end('failed', String(error))
  }
}

function isSolved({ tests }: Problem, run: Run | undefined): boolean {
  return run?.results.filter(({ passed }) => passed).length === tests.length
}
