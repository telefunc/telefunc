export { Points }

import React from 'react'
import PermissionPoint from './samples/PermissionPoint.mdx'
import ReturnPoint from './samples/ReturnPoint.mdx'
import TypesPoint from './samples/TypesPoint.mdx'

const points = [
  {
    title: 'Return everything at once',
    text: 'A chat room, a shared document and the project’s files, all from one call to your own server.',
    href: '/realtime',
    Code: ReturnPoint,
  },
  {
    title: 'One check, also for live data',
    text: 'The same line guards the first load and every update after it.',
    href: '/permissions',
    Code: PermissionPoint,
  },
  {
    title: 'Your types are the validation',
    text: 'Your build turns them into checks. Any other role is refused, and you never wrote a schema.',
    href: '/validation',
    Code: TypesPoint,
  },
]

function Points() {
  return (
    <ul className="points">
      {points.map(({ title, text, href, Code }) => (
        <li key={title}>
          <div>
            <h3>
              <a href={href}>{title}</a>
            </h3>
            <p>{text}</p>
          </div>
          <div className="code-panel">
            <Code />
          </div>
        </li>
      ))}
    </ul>
  )
}
