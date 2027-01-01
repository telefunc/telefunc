export { Browser, Server }

import React, { type ReactNode } from 'react'
import { CALL, type Scene, TRAVEL, glow, joined, messages, tasks, words } from './story'

function Browser({ name, time, change, title }: Scene) {
  const received = time - TRAVEL
  return (
    <>
      <Line>
        <b>import</b> {'{ '}
        <span style={title}>{name}</span>
        {' } '}
        <b>from</b> <q>'./App.telefunc'</q>
      </Line>
      <Line light={glow(time, CALL - 0.3, CALL)}>
        <b>const</b>{' '}
        <span style={title}>
          {name === 'onLoad' && 'live'}
          {name === 'onNews' && 'text'}
          {name === 'onChat' && 'room'}
        </span>
        {' = '}
        <span style={title}>
          {name !== 'onNews' && <b>await </b>}
          <u>{name}</u>()
        </span>
      </Line>
      <div style={change}>
        {name === 'onLoad' && (
          <>
            <Line light={glow(received, tasks[0].at, tasks[1].at)}>
              <u>show</u>(live.data)
            </Line>
            <Line light={glow(received, tasks[2].at, 4.8)}>
              live.<u>onChange</u>(() =&gt; <u>show</u>(live.data))
            </Line>
          </>
        )}
        {name === 'onNews' && (
          <>
            <Line>
              <b>for await</b> (<b>const</b> word <b>of</b> text)
            </Line>
            <Line light={pulse(words, received)}>
              {'  '}
              <u>append</u>(word)
            </Line>
          </>
        )}
        {name === 'onChat' && (
          <>
            <Line light={glow(received, joined, 2)}>
              <u>show</u>(room.<u>getParticipants</u>())
            </Line>
            <Line light={pulse(messages, received)}>
              room.<u>subscribe</u>(showMessage)
            </Line>
          </>
        )}
      </div>
    </>
  )
}

function Server({ name, time, change, title }: Scene) {
  const sending = time + 0.22
  return (
    <>
      <Line light={glow(time, CALL + TRAVEL, 1.24)}>
        <b>export async function</b>
        <span style={title}>
          {name === 'onNews' && <b>*</b>} <u>{name}</u>() {'{'}
        </span>
      </Line>
      <Line>
        {'  '}
        <b>const</b>{' '}
        <span style={change}>
          {name === 'onLoad' && (
            <>
              rows = db.<u>select</u>().<u>from</u>(todos)
            </>
          )}
          {name === 'onNews' && (
            <>
              question = <q>'What’s new?'</q>
            </>
          )}
          {name === 'onChat' && (
            <>
              id = <q>'launch'</q>
            </>
          )}
        </span>
      </Line>
      <div style={change}>
        {name === 'onLoad' && (
          <Line light={pulse(tasks, sending)}>
            {'  '}
            <b>return await</b> rows.<u>live</u>()
          </Line>
        )}
        {name === 'onNews' && (
          <Line light={pulse(words, sending)}>
            {'  '}
            <b>yield*</b> ai.<u>streamText</u>({'{ question }'})
          </Line>
        )}
        {name === 'onChat' && (
          <Line light={glow(time, 1.25, joined)}>
            {'  '}
            <b>return await</b> Room.<u>getOrCreate</u>(id)
          </Line>
        )}
      </div>
      <Line>{'}'}</Line>
    </>
  )
}

function Line({ light = 0, children }: { light?: number; children: ReactNode }) {
  return (
    <code className="code-line">
      <i style={{ opacity: light }} />
      {children}
    </code>
  )
}

function pulse(values: { at: number }[], time: number) {
  return Math.max(...values.map(({ at }) => glow(time, at, at + 0.22)))
}
