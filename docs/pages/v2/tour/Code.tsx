export { Code }

import React from 'react'
import { glide } from '../../index/film/time'
import type { Light } from './examples'

const KEYWORDS = 'import|from|export|async|function\\*?|const|return|await|yield\\*?|for|of|new'
const TOKENS = new RegExp(`('[^']*'|\`[^\`]*\`)|\\b(${KEYWORDS})(?![\\w(])|(\\w+)(?=\\()`, 'g')

/** The lines that run are lit */
function Code({ code, lights, time }: { code: string; lights: Light[]; time: number }) {
  return (
    <div className="tour-code">
      {code.split('\n').map((line, i) => (
        <code key={i} className="code-line">
          <i style={{ opacity: getLight(lights, i, time) }} />
          <Tokens line={line} />
        </code>
      ))}
    </div>
  )
}

function Tokens({ line }: { line: string }) {
  const parts = []
  let end = 0
  for (const match of line.matchAll(TOKENS)) {
    const [token, text, keyword, name] = match
    parts.push(line.slice(end, match.index))
    if (text) parts.push(<q key={match.index}>{text}</q>)
    if (keyword) parts.push(<b key={match.index}>{keyword}</b>)
    if (name) parts.push(<u key={match.index}>{name}</u>)
    end = match.index + token.length
  }
  return [...parts, line.slice(end)]
}

function getLight(lights: Light[], line: number, time: number) {
  const own = lights.filter(([lit]) => lit === line)
  return Math.max(0, ...own.map(([, from, to]) => glide((time - from) / 0.18) - glide((time - to) / 0.42)))
}
