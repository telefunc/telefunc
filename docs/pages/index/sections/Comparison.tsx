export { Comparison }

import React from 'react'

const YES = true
const NO = false

const tools = ['Telefunc', 'tRPC', 'Convex']
const rows: { name: string; answers: boolean[] }[] = [
  { name: 'Call your server like a function', answers: [YES, YES, YES] },
  { name: 'Pages update when your data changes', answers: [YES, NO, YES] },
  { name: 'Chat, live cursors, who’s online', answers: [YES, NO, YES] },
  { name: 'Several people edit one document', answers: [YES, NO, YES] },
  { name: 'Keep your own database', answers: [YES, YES, NO] },
  { name: 'Runs on your own server', answers: [YES, YES, NO] },
  { name: 'Input checks from your TypeScript types', answers: [YES, NO, NO] },
  { name: 'A hosted backend', answers: [NO, NO, YES] },
]

function Comparison() {
  return (
    <div className="comparison">
      <table>
        <thead>
          <tr>
            <td>What’s included</td>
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
