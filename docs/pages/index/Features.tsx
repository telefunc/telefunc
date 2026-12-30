export { Features }

import React from 'react'

const features = [
  {
    name: 'Live queries',
    text: 'Every open page follows your database.',
    href: '/live',
  },
  {
    name: 'Rooms',
    text: 'Chat, live cursors and games, with everyone in one place.',
    href: '/room',
  },
  {
    name: 'Shared documents',
    text: 'Several people write in one text, and no change gets lost.',
    href: '/yjs',
  },
  {
    name: 'Streams',
    text: 'Show an AI answer or a report while it’s being made.',
    href: '/stream',
  },
  {
    name: 'Channels',
    text: 'An open line between browser and server, in both directions.',
    href: '/channel',
  },
  {
    name: 'Files',
    text: 'Upload and download large files, and show the progress.',
    href: '/file-upload',
  },
]

function Features() {
  return (
    <ul className="features">
      {features.map(({ name, text, href }) => (
        <li key={name}>
          <a href={href}>
            <strong>{name}</strong>
            <span className="feature-text">{text}</span>
            <span className="feature-arrow" aria-hidden="true" />
          </a>
        </li>
      ))}
      <li className="feature-soon">
        <strong>Media</strong>
        <span className="feature-text">Audio and video calls, and screen sharing.</span>
        <span className="feature-badge">Coming soon</span>
      </li>
    </ul>
  )
}
