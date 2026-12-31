export { Features }

import React from 'react'

const features = [
  { name: 'Live queries', text: 'Keep pages in sync when your app writes to the database.', href: '/live' },
  { name: 'Rooms', text: 'Show who’s online, share cursors and chat.', href: '/room' },
  { name: 'Shared documents', text: 'Let several people edit the same text at once.', href: '/yjs' },
  { name: 'Streams', text: 'Show an AI answer as it’s written.', href: '/stream' },
  { name: 'Channels', text: 'Send updates both ways between browser and server.', href: '/channel' },
  { name: 'Files', text: 'Show progress as you upload or download a file.', href: '/file-upload' },
]

function Features() {
  return (
    <ul className="features">
      {features.map(({ name, text, href }) => (
        <li key={name}>
          <a href={href}>
            <strong>{name}</strong>
            <span>{text}</span>
            <i aria-hidden="true" />
          </a>
        </li>
      ))}
      <li className="feature-soon">
        <strong>Media</strong>
        <span>Audio and video calls, and screen sharing.</span>
        <em>Coming soon</em>
      </li>
    </ul>
  )
}
