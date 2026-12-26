export { Install }

import React, { useState } from 'react'

const command = 'npm install telefunc'

function Install() {
  const [isCopied, setIsCopied] = useState(false)
  const copy = async () => {
    await navigator.clipboard.writeText(command)
    setIsCopied(true)
    setTimeout(() => setIsCopied(false), 1600)
  }
  return (
    <button type="button" className="install" onClick={copy}>
      <code>{command}</code>
      <span role="status">
        {!isCopied && 'Copy'}
        {isCopied && 'Copied'}
      </span>
    </button>
  )
}
