export { CopyPrompt, Prompt }

import React, { useState } from 'react'
import './CopyPrompt.css'

const PROMPT = `Use Telefunc for calls to the server and for everything live.
Docs: https://telefunc.com/llms.txt`

/** A prompt that the reader sees, and the button that copies it */
function Prompt({ children = PROMPT }: { children?: string }) {
  return (
    <div className="prompt">
      <p>{children}</p>
      <CopyPrompt prompt={children} />
    </div>
  )
}

function CopyPrompt({ prompt = PROMPT }: { prompt?: string }) {
  const [status, setStatus] = useState('idle')

  async function copy() {
    try {
      await navigator.clipboard.writeText(prompt)
      setStatus('copied')
    } catch {
      setStatus('manual')
    }
  }

  const text = (
    <textarea
      readOnly
      className="copy-prompt-text"
      autoFocus={status === 'manual'}
      aria-label="Copy this for your agent"
      onFocus={(event) => event.currentTarget.select()}
      value={prompt}
    />
  )
  if (status === 'manual') return text

  let label = 'Copy for your agent'
  if (status === 'copied') label = 'Copied to clipboard'
  return (
    <>
      <noscript>{text}</noscript>
      <button
        type="button"
        className="copy-prompt"
        title={prompt}
        onClick={copy}
        onBlur={() => setStatus('idle')}
        aria-live="polite"
      >
        <svg viewBox="0 0 20 20" aria-hidden="true">
          {status === 'idle' && <path d="M7 7h10v11H7z M13 5V2H3v11h2" />}
          {status === 'copied' && <path d="m3 10 5 5 9-10" />}
        </svg>
        {label}
      </button>
    </>
  )
}
