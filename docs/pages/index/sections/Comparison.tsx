export { Comparison }

import React from 'react'

const YES = true
const NO = false

const tools = ['Telefunc', 'tRPC', 'Convex', 'Ably']
const rows = [
  { name: 'Runs inside your app', answers: [YES, YES, NO, NO] },
  { name: 'Keeps your database and ORM', answers: [YES, YES, NO, YES] },
  { name: 'Live queries on your database', answers: [YES, NO, NO, NO] },
  { name: 'Typed server calls', answers: [YES, YES, YES, NO] },
  { name: 'Input checks from your types', answers: [YES, NO, NO, NO] },
  { name: 'Presence, rooms and cursors', answers: [YES, NO, YES, YES] },
  { name: 'Text editing together', answers: [YES, NO, YES, NO] },
  { name: 'Hosted for you', answers: [NO, NO, YES, YES] },
]

function Comparison() {
  return (
    <div className="comparison">
      <table>
        <thead>
          <tr>
            <th scope="col">What’s included</th>
            {tools.map((tool) => (
              <th key={tool} scope="col">
                {tool}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map(({ name, answers }) => (
            <tr key={name}>
              <th scope="row">{name}</th>
              {answers.map((answer, i) => (
                <td key={tools[i]}>
                  <Mark isYes={answer} />
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}

function Mark({ isYes }: { isYes: boolean }) {
  if (isYes) {
    return (
      <svg className="yes" viewBox="0 0 20 20" role="img" aria-label="Yes">
        <path d="m4.5 10.5 3.8 3.8 7.2-8.2" />
      </svg>
    )
  }
  return (
    <svg className="no" viewBox="0 0 20 20" role="img" aria-label="No">
      <path d="M6 10h8" />
    </svg>
  )
}
