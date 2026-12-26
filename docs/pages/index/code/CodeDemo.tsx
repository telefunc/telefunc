export { CodeDemo }

import React, { useState } from 'react'
import { Tabs } from '../Tabs'
import { CallDemo } from './CallDemo'
import { ChatDemo } from './ChatDemo'
import { type Example, examples } from './examples'
import './code.css'

function CodeDemo() {
  const [example, setExample] = useState<Example>(examples[0])
  const onChange = (name: string) => setExample(examples.find((other) => other.name === name) ?? example)
  return (
    <>
      <Tabs names={examples.map(({ name }) => name)} current={example.name} onChange={onChange} />
      <ExampleDemo key={example.name} example={example} />
      <a className="code-more" href={example.href}>
        Read the guide
      </a>
    </>
  )
}

function ExampleDemo({ example }: { example: Example }) {
  if ('chat' in example) return <ChatDemo example={example} />
  return <CallDemo example={example} />
}
