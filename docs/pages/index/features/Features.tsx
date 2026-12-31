export { Features }

import React, { useEffect, useRef, useState } from 'react'
import { createPicture, play } from '../../../components/Picture/play'
import { Channels, Files, LiveQueries, Rooms, SharedDocuments, Streams } from './Pictures'
import { duration } from './story'
import './features.css'

const features = [
  {
    Scene: LiveQueries,
    name: 'Live queries',
    text: 'Keep pages in sync when your app writes to the database.',
    href: '/live',
  },
  { Scene: Rooms, name: 'Rooms', text: 'Show who’s online, share cursors and chat.', href: '/room' },
  {
    Scene: SharedDocuments,
    name: 'Shared documents',
    text: 'Let several people edit the same text at once.',
    href: '/yjs',
  },
  { Scene: Streams, name: 'Streams', text: 'Show an AI answer as it’s written.', href: '/stream' },
  { Scene: Channels, name: 'Channels', text: 'Send updates both ways between browser and server.', href: '/channel' },
  { Scene: Files, name: 'Files', text: 'Show progress as you upload or download a file.', href: '/file-upload' },
]

function Features() {
  const list = useRef<HTMLUListElement>(null)
  const [pictures] = useState(() => features.map(() => createPicture(duration)))
  useEffect(() => {
    if (list.current) return play(Array.from(list.current.querySelectorAll('svg')), pictures)
  }, [pictures])

  return (
    <ul className="features" ref={list}>
      {features.map(({ Scene, name, text, href }, i) => (
        <li key={name}>
          <a href={href}>
            <svg className="picture" viewBox="0 0 320 152" aria-hidden="true">
              <Scene move={pictures[i].move} />
            </svg>
            <strong>{name}</strong>
            <span>{text}</span>
          </a>
        </li>
      ))}
      <li className="feature-soon">
        <b>Media</b>
        <span>Audio and video calls, and screen sharing.</span>
        <em>Coming soon</em>
      </li>
    </ul>
  )
}
