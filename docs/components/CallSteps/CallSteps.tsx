export { CallSteps }

import React from 'react'
import './CallSteps.css'

const steps = [
  {
    isServer: false,
    title: 'Your page calls the function',
    code: "const todo = await onNewTodo('Buy milk')",
  },
  {
    isServer: false,
    title: 'Telefunc sends the function name, arguments and file path',
    code: 'POST /_telefunc  { "name": "onNewTodo", "args": ["Buy milk"], "file": "/src/TodoList.telefunc.ts" }',
  },
  {
    isServer: true,
    title: 'Telefunc checks the arguments, and runs your function',
    code: 'return await db.orm.public.Todo.create({ userId: user.id, text })',
  },
  {
    isServer: true,
    title: 'What it returns goes back',
    code: '200  { "ret": { "id": 7, "userId": "1", "text": "Buy milk" } }',
  },
  {
    isServer: false,
    title: 'Your page gets the value, with its type',
    code: "todo.text // 'Buy milk'",
  },
]

/** One call, from the browser to the server and back */
function CallSteps() {
  return (
    <ol className="call-steps">
      {steps.map(({ isServer, title, code }) => (
        <li key={title} data-server={isServer}>
          <span className="call-steps-side">{getSide(isServer)}</span>
          <p>{title}</p>
          <code>{code}</code>
        </li>
      ))}
    </ol>
  )
}

function getSide(isServer: boolean) {
  if (isServer) return 'On your server'
  return 'In the browser'
}
