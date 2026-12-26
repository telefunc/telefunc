export { CodeDemo }

import React, { useState } from 'react'
import { Tabs } from '../Tabs'
import { ChatDemo } from './ChatDemo'
import { DocumentCodeDemo } from './DocumentCodeDemo'
import { type Example, examples } from './examples'
import { LiveDemo } from './LiveDemo'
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
  if ('live' in example) return <LiveDemo example={example} />
  return <DocumentCodeDemo example={example} />
}
