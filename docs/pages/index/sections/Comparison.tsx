export { Comparison }

import React from 'react'

const YES = true
const NO = false

const tools = ['Telefunc', 'tRPC', 'Convex']
const rows: { name: string; answers: boolean[] }[] = [
  { name: 'Call your server like a function', answers: [YES, YES, YES] },
  { name: 'Pages follow your data by themselves', answers: [YES, NO, YES] },
  { name: 'Chat, live cursors, who’s online', answers: [YES, NO, YES] },
  { name: 'Several people edit one document', answers: [YES, NO, YES] },
  { name: 'Your own database and ORM', answers: [YES, YES, NO] },
  { name: 'Runs inside your own app', answers: [YES, YES, NO] },
  { name: 'TypeScript types check what comes in', answers: [YES, NO, NO] },
  { name: 'Hosts everything for you', answers: [NO, NO, YES] },
]

function Comparison() {
  return (
    <div className="comparison">
      <table>
        <thead>
          <tr>
            <td />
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
