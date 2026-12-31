export { Prompt }

import React from 'react'
import { CopyPrompt, PROMPT } from '../../components/CopyPrompt/CopyPrompt'

/** What the reader tells their agent, to read and to copy */
function Prompt() {
  return (
    <div className="prompt">
      <p>{PROMPT}</p>
      <CopyPrompt />
    </div>
  )
}
