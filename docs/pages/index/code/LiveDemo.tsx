export { LiveDemo }

import React, { useRef } from 'react'
import { TEAMMATE, YOU, useSync } from '../demo/useSync'
import { CodePanel } from './CodePanel'
import type { LiveExample } from './examples'
import { Rows } from './Rows'
import { useDraft } from './useDraft'

/** Someone adds a row to the database, and the page shows it without asking for it */
function LiveDemo({ example }: { example: LiveExample }) {
  const { rows, script } = example.live
  const ref = useRef<HTMLDivElement>(null)
  const { windows, send, getVisible } = useSync<string>()
  const insert = (text: string) => send(TEAMMATE, text)
  const { onSubmit, input } = useDraft(ref, { script, onSend: insert })

  return (
    <div ref={ref} className="windows code-demo">
      <CodePanel ref={windows[YOU]} title="In the browser" code={example.browser}>
        <Rows label="Every open page" rows={[...rows, ...getVisible(YOU)]} firstNew={rows.length} live="polite" />
      </CodePanel>
      <CodePanel ref={windows[TEAMMATE]} title="On your server" code={example.server}>
        <Rows label="Your database" rows={[...rows, ...getVisible(TEAMMATE)]} firstNew={rows.length} />
        <form className="code-try" onSubmit={onSubmit}>
          <input aria-label="New todo" maxLength={40} autoComplete="off" placeholder="Someone adds a todo" {...input} />
          <button type="submit">Insert</button>
        </form>
      </CodePanel>
    </div>
  )
}
