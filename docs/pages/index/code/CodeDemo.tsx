export { CodeDemo }

import React, { useId, useRef, useState } from 'react'
import { LATENCY } from '../demo/useSync'
import { wait } from '../demo/useTeammate'
import { sendSignal } from '../signal/signal'
import { Tabs } from '../Tabs'
import { type Example, examples } from './examples'
import './code.css'

const VISIBLE_ROWS = 2

function CodeDemo() {
  const [example, setExample] = useState(examples[0])
  const onChange = (name: string) => setExample(examples.find((other) => other.name === name) ?? example)
  return (
    <>
      <Tabs names={examples.map(({ name }) => name)} current={example.name} onChange={onChange} />
      <ExampleDemo key={example.name} example={example} />
      <a className="code-more" href={example.href}>
        Read the guide
      </a>
    </>
  )
}

/** One call: from the browser's code to the server's, and back */
function ExampleDemo({ example }: { example: Example }) {
  const browser = useRef<HTMLDivElement>(null)
  const server = useRef<HTMLDivElement>(null)
  const fieldId = useId()
  const [value, setValue] = useState(example.value)
  const [rows, setRows] = useState(example.rows)
  const [isRunning, setIsRunning] = useState(false)

  const run = async (event: React.FormEvent) => {
    event.preventDefault()
    if (isRunning || !browser.current || !server.current || !value.trim()) return
    setIsRunning(true)
    if (!example.isFixed) setValue('')
    sendSignal(browser.current, server.current)
    await wait(LATENCY)
    for (const newRows of example.run(value, rows)) {
      setRows(newRows)
      if (server.current && browser.current) sendSignal(server.current, browser.current)
      await wait(130)
    }
    setIsRunning(false)
  }

  // A changed row flashes, but not at each word of an answer
  const getKey = (row: string, i: number) => {
    if (example.isFixed) return i
    return `${i}-${row}`
  }

  return (
    <div className="code-demo">
      <div ref={browser} className="code-panel">
        <div className="code-title">
          In the browser <span>{example.browser.file}</span>
        </div>
        <example.browser.Code />
        <form className="code-try" onSubmit={run}>
          <label className="sr-only" htmlFor={fieldId}>
            {example.field}
          </label>
          <input
            id={fieldId}
            value={value}
            maxLength={40}
            readOnly={example.isFixed}
            autoComplete="off"
            placeholder={example.field}
            onChange={(event) => setValue(event.target.value)}
          />
          <button type="submit" aria-disabled={isRunning}>
            {example.button}
          </button>
        </form>
      </div>
      <div ref={server} className="code-panel">
        <div className="code-title">
          On your server <span>{example.server.file}</span>
        </div>
        <example.server.Code />
        <p className="code-label">{example.result}</p>
        <ul className="code-rows" aria-live="polite" aria-busy={isRunning}>
          {rows
            .map((row, i) => ({ row, i }))
            .slice(-VISIBLE_ROWS)
            .map(({ row, i }) => (
              <li key={getKey(row, i)} data-new={row !== example.rows[i]}>
                {row}
              </li>
            ))}
        </ul>
      </div>
    </div>
  )
}
