export { CodeDemo }

import React, { useRef, useState } from 'react'
import { sendSignal } from '../signal/signal'
import BrowserCode from './Browser.mdx'
import ServerCode from './Server.mdx'
import './code.css'

const VISIBLE_TODOS = 2

/** One call: from the browser's code to the server's, and back */
function CodeDemo() {
  const browser = useRef<HTMLDivElement>(null)
  const server = useRef<HTMLDivElement>(null)
  const [text, setText] = useState('Send the invoice')
  const [todos, setTodos] = useState(['Update the pricing page'])
  const [isRunning, setIsRunning] = useState(false)

  const add = async (event: React.FormEvent) => {
    event.preventDefault()
    if (!browser.current || !server.current || !text.trim()) return
    setIsRunning(true)
    await sendSignal(browser.current, server.current)
    setTodos((before) => [...before, text])
    await sendSignal(server.current, browser.current)
    setText('')
    setIsRunning(false)
  }

  return (
    <div className="code-demo">
      <div ref={browser} className="code-panel">
        <div className="code-title">In the browser</div>
        <BrowserCode />
        <form className="code-try" onSubmit={add}>
          <label className="sr-only" htmlFor="landing-todo">
            New todo
          </label>
          <input
            id="landing-todo"
            value={text}
            maxLength={40}
            autoComplete="off"
            placeholder="New todo"
            onChange={(event) => setText(event.target.value)}
          />
          <button type="submit" disabled={isRunning}>
            Add
          </button>
        </form>
      </div>
      <div ref={server} className="code-panel">
        <div className="code-title">On your server</div>
        <ServerCode />
        <ul className="code-rows" aria-live="polite">
          {todos
            .map((todo, i) => ({ todo, i }))
            .slice(-VISIBLE_TODOS)
            .map(({ todo, i }) => (
              <li key={i} data-new={i > 0}>
                {todo}
              </li>
            ))}
        </ul>
      </div>
    </div>
  )
}
