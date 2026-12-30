export { DocumentCodeDemo }

import React, { useRef } from 'react'
import { SharedText } from '../demo/DocumentWindow'
import { type Round, goToEnd, select, type, useDocument } from '../demo/useDocument'
import { TEAMMATE, YOU } from '../demo/useSync'
import { CodePanel } from './CodePanel'
import type { DocumentExample } from './examples'

const rounds: Round[] = [
  {
    yours: [{ pause: 700, run: goToEnd }, ...type('\nI’ll book a table.', 110)],
    teammates: [{ pause: 700, run: select('at noon') }, ...type('at 12:30', 190)],
  },
  {
    yours: [{ pause: 900, run: select('a table') }, ...type('two tables', 170)],
    teammates: [{ pause: 700, run: goToEnd }, ...type('\nI’ll ask who’s coming.', 100)],
  },
]

/** Two people write in the document that the server returned */
function DocumentCodeDemo({ example }: { example: DocumentExample }) {
  const ref = useRef<HTMLDivElement>(null)
  const { windows, getEditor } = useDocument(ref, { text: example.text, rounds })
  return (
    <div ref={ref} className="windows code-demo">
      <CodePanel ref={windows[YOU]} title="In the browser" code={example.browser}>
        <p className="code-label">Your screen</p>
        <div className="code-document">
          <SharedText title="Your screen" {...getEditor(YOU)} />
        </div>
      </CodePanel>
      <CodePanel ref={windows[TEAMMATE]} title="On your server" code={example.server}>
        <p className="code-label">Your teammate’s screen</p>
        <div className="code-document">
          <SharedText title="Your teammate’s screen" {...getEditor(TEAMMATE)} />
        </div>
      </CodePanel>
    </div>
  )
}
