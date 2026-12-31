export { CopyPrompt }

import React, { useState } from 'react'

const PROMPT = `Use Telefunc for calls to the server and for everything live.
Docs: https://telefunc.com/llms.txt`

/** Copies what a visitor tells their agent */
function CopyPrompt() {
  const [isCopied, setIsCopied] = useState(false)
  const copy = async () => {
    await navigator.clipboard.writeText(PROMPT)
    setIsCopied(true)
  }
  let label = 'Copy for your agent'
  if (isCopied) label = 'Copied. Paste it to your agent'
  return (
    <button type="button" className="copy-prompt" title={PROMPT} onClick={copy}>
      <span aria-live="polite">{label}</span>
    </button>
  )
}
