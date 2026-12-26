export { CallDemo }

import React, { useRef, useState } from 'react'
import { LATENCY } from '../demo/useSync'
import { wait } from '../demo/useTeammate'
import { sendSignal } from '../signal/signal'
import { CodePanel } from './CodePanel'
import type { CallExample } from './examples'

const VISIBLE_ROWS = 2

/** One call: from the browser's code to the server's, and back */
function CallDemo({ example }: { example: CallExample }) {
  const { call } = example
  const browser = useRef<HTMLDivElement>(null)
  const server = useRef<HTMLDivElement>(null)
  const [value, setValue] = useState(call.value)
  const [rows, setRows] = useState(call.rows)

  const add = async (event: React.FormEvent) => {
    event.preventDefault()
    if (!browser.current || !server.current || !value.trim()) return
    setValue('')
    sendSignal(browser.current, server.current)
    await wait(LATENCY)
    setRows((before) => [...before, value])
  }

  return (
    <div className="code-demo">
      <CodePanel ref={browser} title="In the browser" code={example.browser}>
        <form className="code-try" onSubmit={add}>
          <input
            aria-label="New todo"
            value={value}
            maxLength={40}
            autoComplete="off"
            placeholder="New todo"
            onChange={(event) => setValue(event.target.value)}
          />
          <button type="submit">Add</button>
        </form>
      </CodePanel>
      <CodePanel ref={server} title="On your server" code={example.server}>
        <p className="code-label">{call.result}</p>
        <ul className="code-rows" aria-live="polite">
          {rows
            .map((row, i) => ({ row, i }))
            .slice(-VISIBLE_ROWS)
            .map(({ row, i }) => (
              <li key={i} data-new={i >= call.rows.length}>
                {row}
              </li>
            ))}
        </ul>
      </CodePanel>
    </div>
  )
}
