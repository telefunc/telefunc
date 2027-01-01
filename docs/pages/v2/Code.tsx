export { Code }

import React, { type ReactNode } from 'react'
import Browser from './Browser.mdx'
import Server from './Server.mdx'

function Code() {
  return (
    <div className="v2-code">
      <Pane name="On your server" file="Board.telefunc.ts">
        <Server />
      </Pane>
      <Pane name="In the browser" file="Board.ts">
        <Browser />
      </Pane>
    </div>
  )
}

function Pane({ name, file, children }: { name: string; file: string; children: ReactNode }) {
  return (
    <div>
      <div className="v2-caption">
        <h3>{name}</h3>
        <small>
          <code>{file}</code>
        </small>
      </div>
      {children}
    </div>
  )
}
