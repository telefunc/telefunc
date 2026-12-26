export { LiveDemo }

import React, { useRef, useState } from 'react'
import { LATENCY } from '../demo/useSync'
import { wait } from '../demo/useTeammate'
import { sendSignal } from '../signal/signal'
import { CodePanel } from './CodePanel'
import type { LiveExample } from './examples'
import { Rows } from './Rows'
import { useDraft } from './useDraft'

/** Someone adds a row to the database, and the page shows it without asking for it */
function LiveDemo({ example }: { example: LiveExample }) {
  const { rows, script } = example.live
  const ref = useRef<HTMLDivElement>(null)
  const browser = useRef<HTMLDivElement>(null)
  const server = useRef<HTMLDivElement>(null)
  const [databaseRows, setDatabaseRows] = useState(rows)
  const [pageRows, setPageRows] = useState(rows)

  const insert = async (text: string) => {
    if (!browser.current || !server.current) return
    setDatabaseRows((before) => [...before, text])
    sendSignal(server.current, browser.current)
    await wait(LATENCY)
    setPageRows((before) => [...before, text])
  }
  const { onSubmit, input } = useDraft(ref, { script, onSend: insert })

  return (
    <div ref={ref} className="code-demo">
      <CodePanel ref={browser} title="In the browser" code={example.browser}>
        <Rows label="Every open page" rows={pageRows} firstNew={rows.length} isAnnounced />
      </CodePanel>
      <CodePanel ref={server} title="On your server" code={example.server}>
        <Rows label="Your database" rows={databaseRows} firstNew={rows.length} />
        <form className="code-try" onSubmit={onSubmit}>
          <input aria-label="New todo" maxLength={40} autoComplete="off" placeholder="Someone adds a todo" {...input} />
          <button type="submit">Insert</button>
        </form>
      </CodePanel>
    </div>
  )
}
