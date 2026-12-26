export { CallDemo }

import React, { useEffect, useRef, useState } from 'react'
import { LATENCY } from '../demo/useSync'
import { wait } from '../demo/useTeammate'
import { sendSignal } from '../signal/signal'
import { useActive } from '../useActive'
import { CodePanel } from './CodePanel'
import type { CallExample } from './examples'

const VISIBLE_ROWS = 3
/** Long enough to see that the server answers after it was called */
const SERVER_TIME = 380

/** A call goes to the server, and the new list comes back. It plays by itself until the visitor writes. */
function CallDemo({ example }: { example: CallExample }) {
  const { call } = example
  const ref = useRef<HTMLDivElement>(null)
  const isActive = useActive(ref)
  const browser = useRef<HTMLDivElement>(null)
  const server = useRef<HTMLDivElement>(null)
  const [draft, setDraft] = useState('')
  const [isYourTurn, setIsYourTurn] = useState(false)
  const [databaseRows, setDatabaseRows] = useState(call.rows)
  const [pageRows, setPageRows] = useState(call.rows)
  const playedCount = useRef(0)

  /** What everyone who shows the list gets */
  const insert = async (text: string) => {
    if (!browser.current || !server.current) return
    setDatabaseRows((before) => [...before, text])
    await wait(SERVER_TIME)
    if (!browser.current || !server.current) return
    sendSignal(server.current, browser.current)
    await wait(LATENCY)
    setPageRows((before) => [...before, text])
  }
  const add = async (text: string) => {
    if (!browser.current || !server.current) return
    setDraft('')
    sendSignal(browser.current, server.current)
    await wait(LATENCY)
    await insert(text)
  }

  const play = async (signal: AbortSignal) => {
    await wait(500)
    while (!signal.aborted && playedCount.current < call.script.length) {
      const { text, isFromOthers } = call.script[playedCount.current]
      for (let length = 1; length <= text.length && !isFromOthers; length++) {
        setDraft(text.slice(0, length))
        await wait(28)
        if (signal.aborted) return
      }
      playedCount.current++
      if (isFromOthers) await insert(text)
      else await add(text)
      await wait(850)
    }
  }
  useEffect(() => {
    if (!isActive || isYourTurn) return
    const events = new AbortController()
    play(events.signal)
    return () => events.abort()
  }, [isActive, isYourTurn])

  const takeOver = () => {
    if (isYourTurn) return
    setIsYourTurn(true)
    setDraft('')
  }
  const submit = (event: React.FormEvent) => {
    event.preventDefault()
    const text = draft.trim()
    if (isYourTurn && text) add(text)
  }

  return (
    <div ref={ref} className="code-demo">
      <CodePanel ref={browser} title="In the browser" code={example.browser}>
        <Rows label="On the page" rows={pageRows} firstNew={call.rows.length} isAnnounced />
        <form className="code-try" onSubmit={submit}>
          <input
            aria-label="New todo"
            value={draft}
            maxLength={40}
            autoComplete="off"
            placeholder="New todo"
            onFocus={takeOver}
            onChange={(event) => setDraft(event.target.value)}
          />
          <button type="submit">Add</button>
        </form>
      </CodePanel>
      <CodePanel ref={server} title="On your server" code={example.server}>
        <Rows label="In your database" rows={databaseRows} firstNew={call.rows.length} />
      </CodePanel>
    </div>
  )
}

type RowsProps = { label: string; rows: string[]; firstNew: number; isAnnounced?: boolean }

function Rows({ label, rows, firstNew, isAnnounced }: RowsProps) {
  const first = Math.max(0, rows.length - VISIBLE_ROWS)
  return (
    <>
      <p className="code-label">{label}</p>
      <ul className="code-rows" role="log" aria-live={getLive(isAnnounced)}>
        {rows.slice(first).map((row, i) => (
          <li key={first + i} data-new={first + i >= firstNew}>
            {row}
          </li>
        ))}
      </ul>
    </>
  )
}

/** Only one side is read out, since both say the same */
function getLive(isAnnounced = false) {
  if (isAnnounced) return 'polite'
  return 'off'
}
