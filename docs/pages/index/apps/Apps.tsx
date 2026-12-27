export { Apps }

import React, { useState } from 'react'
import { DemoPicture } from '../../../components/LiveDemo/DemoPicture'
import { demos } from '../../../components/LiveDemo/demos'
import { LiveDemo } from '../../../components/LiveDemo/LiveDemo'
import { Tabs } from '../Tabs'
import './apps.css'

const apps = [
  { key: 'whiteboard', action: 'Draw on it' },
  { key: 'kanban', action: 'Move a card' },
] as const

const moreApps = [
  { ...demos.drawingGame, text: 'One of you draws, the others guess. Alone, you play with the computer.' },
  { ...demos.pairProgramming, text: 'Fix a small program together, and watch its tests run.' },
]

/** Two apps to use right here, and two more behind a link */
function Apps() {
  const [{ key, action }, setApp] = useState<(typeof apps)[number]>(apps[0])
  const { name, href } = demos[key]
  const onChange = (name: string) => setApp((app) => apps.find((other) => demos[other.key].name === name) ?? app)
  return (
    <>
      <Tabs names={apps.map((app) => demos[app.key].name)} current={name} onChange={onChange} />
      <LiveDemo key={key} demo={key} action={action} />
      <a className="code-more" href={href}>
        See how it’s made
      </a>
      <ul className="more-apps">
        {moreApps.map((app) => (
          <li key={app.name}>
            <a href={app.href}>
              <DemoPicture demo={app} />
              <strong>{app.name}</strong>
              <span>{app.text}</span>
            </a>
          </li>
        ))}
      </ul>
    </>
  )
}
