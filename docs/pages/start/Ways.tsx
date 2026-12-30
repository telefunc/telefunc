export { Ways }

import React from 'react'
import './Ways.css'

const ways = [
  {
    href: '/start',
    title: 'Next to your components',
    text: 'You import a function from its file. A plugin checks the arguments by their types.',
  },
  {
    href: '/start/object',
    title: 'In one object',
    text: 'You call a function on a client. No plugin, and the style you know from tRPC.',
  },
] as const

/** The two ways to write telefunctions, each with a page of its own */
function Ways({ current }: { current: (typeof ways)[number]['href'] }) {
  return (
    <nav className="ways" aria-label="Where you write your functions">
      {ways.map(({ href, title, text }) => (
        <a key={href} href={href} aria-current={href === current && 'page'}>
          <strong>{title}</strong>
          <span>{text}</span>
        </a>
      ))}
    </nav>
  )
}
