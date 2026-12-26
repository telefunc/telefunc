export { Points }

import React from 'react'
import DatabasePoint from './samples/DatabasePoint.mdx'
import PermissionsPoint from './samples/PermissionsPoint.mdx'
import ValidationPoint from './samples/ValidationPoint.mdx'

const points = [
  {
    title: 'Use your database directly',
    text: 'Run any SQL or ORM query. The browser gets the rows, with their types.',
    href: '/start',
    Code: DatabasePoint,
  },
  {
    title: 'Write permissions as code',
    text: 'Check who’s calling inside the function, in plain TypeScript.',
    href: '/permissions',
    Code: PermissionsPoint,
  },
  {
    title: 'Refuse bad input',
    text: 'Your types are checked on the server. Add your own rules with Zod.',
    href: '/validation',
    Code: ValidationPoint,
  },
]

function Points() {
  return (
    <ul className="points">
      {points.map(({ title, text, href, Code }) => (
        <li key={title}>
          <h3>
            <a href={href}>{title}</a>
          </h3>
          <p>{text}</p>
          <div className="code-panel">
            <Code />
          </div>
        </li>
      ))}
    </ul>
  )
}
