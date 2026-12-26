export { Bench }

import React, { useState } from 'react'
import FunctionCode from './Function.mdx'
import './Bench.css'

const calls = [
  {
    id: 'allowed',
    call: 'onRemoveGrocery(7)',
    who: 'Signed in',
    title: 'It runs.',
    text: 'The number is a number and there’s a user, so your code does its job.',
  },
  {
    id: 'abort',
    call: 'onRemoveGrocery(7)',
    who: 'Signed out',
    title: 'Stopped by your if.',
    text: 'throw Abort() ends the call, and nothing is deleted. The browser gets status 403.',
  },
  {
    id: 'shield',
    call: 'onRemoveGrocery("all")',
    who: 'Signed in, wrong type',
    title: 'It never reaches your code.',
    text: 'You wrote id: number. Telefunc checks it at runtime as well, and refuses anything else.',
  },
] as const
type CallId = (typeof calls)[number]['id']

function Bench() {
  const [selected, setSelected] = useState<CallId>('abort')
  return (
    <div className="bench" data-outcome={selected}>
      <div className="bench-code server-code">
        <FunctionCode />
      </div>
      <fieldset className="bench-calls">
        <legend>Call it from the browser</legend>
        {calls.map(({ id, call, who, title, text }) => (
          <label key={id}>
            <input type="radio" name="bench" value={id} checked={id === selected} onChange={() => setSelected(id)} />
            <span className="bench-call">
              <span className="bench-who">{who}</span>
              <code>{call}</code>
              <span className="bench-result">
                <strong>{title}</strong> {text}
              </span>
            </span>
          </label>
        ))}
      </fieldset>
    </div>
  )
}
