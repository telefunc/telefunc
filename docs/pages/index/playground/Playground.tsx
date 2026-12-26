export { Playground }

import React, { useState } from 'react'
import DataClient from './DataClient.mdx'
import DataServer from './DataServer.mdx'
import LiveClient from './LiveClient.mdx'
import LiveServer from './LiveServer.mdx'
import RoomClient from './RoomClient.mdx'
import RoomServer from './RoomServer.mdx'
import DocumentClient from './DocumentClient.mdx'
import DocumentServer from './DocumentServer.mdx'
import StreamClient from './StreamClient.mdx'
import StreamServer from './StreamServer.mdx'
import { DocumentScreens, GroceryScreens, RoomScreens, StreamScreens } from './screens'
import './Playground.css'

const examples = [
  {
    id: 'data',
    file: 'Groceries.telefunc.ts',
    label: 'Data',
    Server: DataServer,
    Client: DataClient,
    Screens: () => <GroceryScreens isLive={false} />,
    hint: 'Add something on Ada’s screen. Ben sees it when he reloads.',
  },
  {
    id: 'live',
    file: 'Groceries.telefunc.ts',
    label: 'A live query',
    Server: LiveServer,
    Client: LiveClient,
    Screens: () => <GroceryScreens isLive />,
    hint: 'One word more, and Ben sees it too. Take him offline: he catches up when he’s back.',
  },
  {
    id: 'room',
    file: 'Kitchen.telefunc.ts',
    label: 'A room',
    Server: RoomServer,
    Client: RoomClient,
    Screens: RoomScreens,
    hint: 'Move over one screen, and your cursor shows up on the other.',
  },
  {
    id: 'document',
    file: 'Note.telefunc.ts',
    label: 'A document',
    Server: DocumentServer,
    Client: DocumentClient,
    Screens: DocumentScreens,
    hint: 'Type on either screen. It’s the same text.',
  },
  {
    id: 'stream',
    file: 'Dinner.telefunc.ts',
    label: 'A stream',
    Server: StreamServer,
    Client: StreamClient,
    Screens: StreamScreens,
    hint: 'Each piece arrives as the server yields it.',
  },
] as const
type ExampleId = (typeof examples)[number]['id']

function Playground() {
  const [selected, setSelected] = useState<ExampleId>('live')
  return (
    <div className="playground">
      <fieldset className="playground-choices">
        <legend>What should the function return?</legend>
        {examples.map(({ id, label }) => (
          <label key={id}>
            <input
              type="radio"
              name="playground"
              value={id}
              checked={id === selected}
              onChange={() => setSelected(id)}
            />
            <span>{label}</span>
          </label>
        ))}
      </fieldset>
      {/* Every example is rendered, stacked in one cell: the panel is as tall as the longest, and never jumps */}
      <div className="playground-stack">
        {examples.map(({ id, file, Server, Client, Screens, hint }) => (
          <div key={id} className="playground-example" data-selected={id === selected}>
            <div className="playground-server server-code">
              <SideTitle title="Your server" note={file} />
              <Server />
            </div>
            <div className="playground-browser">
              <SideTitle title="Two browsers" note="A simulation" />
              <Screens />
              <p className="playground-hint">{hint}</p>
              <Client />
            </div>
          </div>
        ))}
      </div>
    </div>
  )
}

function SideTitle({ title, note }: { title: string; note: string }) {
  return (
    <p className="side-title">
      <strong>{title}</strong>
      <span>{note}</span>
    </p>
  )
}
