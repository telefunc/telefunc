export { Output, Diagnostics }

import { CircleX, TriangleAlert } from 'lucide-react'
import type { Diagnostic } from './Editor'
import type { Problem } from './problems'
import type { Run } from './shared'

/** What the program printed, under the test that made it do so. */
function Output({ problem, run }: { problem: Problem; run: Run | undefined }) {
  const isEmpty = !run || (run.logs.length === 0 && run.status !== 'failed')
  if (isEmpty) {
    return (
      <p className="px-4 py-2 text-soft">
        What the code prints with <code className="font-mono text-ink">console.log()</code> shows here.
      </p>
    )
  }
  return (
    <div className="px-4 py-1 pb-3 font-mono text-xs/5 wrap-anywhere whitespace-pre-wrap">
      {run.status === 'failed' && <p className="text-fail">{run.note}</p>}
      {problem.tests.map(({ call }, index) => {
        const lines = run.logs.filter(({ test }) => test === index)
        return (
          lines.length > 0 && (
            <section key={call} className="mb-2">
              <h2 className="text-soft">{call.replace('await ', '')}</h2>
              <p className="border-l border-line pl-3">{lines.map(({ text }) => text).join('\n')}</p>
            </section>
          )
        )
      })}
    </div>
  )
}

type DiagnosticsProps = { diagnostics: Diagnostic[]; code: string; onOpen: (index: number) => void }

/** What TypeScript has to say about the code. */
function Diagnostics({ diagnostics, code, onOpen }: DiagnosticsProps) {
  if (diagnostics.length === 0) return <p className="px-4 py-2 text-soft">TypeScript finds nothing wrong.</p>
  return (
    <ul className="px-2 pb-2">
      {diagnostics.map(({ from, message, severity }) => (
        <li key={`${from} ${message}`}>
          <button
            className="flex w-full items-start gap-2 rounded-md px-2 py-1 text-left hover:bg-hover"
            onClick={() => onOpen(from)}
          >
            {severity === 'error' && <CircleX className="mt-0.5 size-4 shrink-0 text-fail" />}
            {severity !== 'error' && <TriangleAlert className="mt-0.5 size-4 shrink-0 text-warn" />}
            <span className="flex-1">{message}</span>
            <span className="text-soft">Line {code.slice(0, from).split('\n').length}</span>
          </button>
        </li>
      ))}
    </ul>
  )
}
