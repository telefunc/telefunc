export { Bench }

import React from 'react'
import FunctionCode from './Function.mdx'
import './Bench.css'

const calls = [
  {
    id: 'allowed',
    call: 'onRemoveGrocery(7)',
    who: 'Signed in',
    title: 'It runs.',
    text: 'The type is right and someone is signed in, so your code runs.',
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
    text: 'You wrote id: number. In production, Telefunc checks that too, and refuses anything else.',
  },
]

function Bench() {
  return (
    <div className="bench">
      <div className="bench-code server-code">
        <FunctionCode />
      </div>
      <fieldset className="bench-calls">
        <legend>Call it from the browser</legend>
        {calls.map(({ id, call, who, title, text }) => (
          <label key={id}>
            <input type="radio" name="bench" value={id} defaultChecked={id === 'abort'} />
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
