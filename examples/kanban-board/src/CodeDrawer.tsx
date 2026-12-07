export { CodeDrawer }

import { useEffect, useRef, useState } from 'react'
import serverCode from './telefunctions.ts?raw'
import clientCode from './useBoard.ts?raw'

const FILES = [
  { name: 'src/telefunctions.ts', environment: 'Server', code: serverCode },
  { name: 'src/useBoard.ts', environment: 'Browser', code: clientCode },
]

const TOKENS =
  /(\/\/.*|\/\*[\s\S]*?\*\/)|('(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*"|`(?:\\.|[^`\\])*`)|\b(export|import|from|const|let|type|function|async|await|return|if|else|throw|try|catch|new|of|typeof|as)\b|\b(\d[\d_]*)\b|([A-Za-z_$][\w$]*)(?=\()/g
const TOKEN_CLASSES = ['comment', 'string', 'keyword', 'number', 'call']
const LEADING_INDENT = /^ */

/** The app's real server and client code, side by side. */
function CodeDrawer({ onClose }: { onClose: () => void }) {
  const dialog = useRef<HTMLDialogElement>(null)
  useEffect(() => {
    dialog.current!.showModal()
  }, [])
  return (
    <dialog
      ref={dialog}
      className="drawer"
      aria-labelledby="drawer-title"
      onCancel={(event) => {
        event.preventDefault()
        onClose()
      }}
    >
      <header className="drawer__header">
        <div>
          <h2 id="drawer-title">The code behind this board</h2>
          <p>
            Every write goes through a telefunction; every open tab refetches the board when D1 changes. No
            invalidation, no sync protocol.
          </p>
        </div>
        <button type="button" className="icon-button" aria-label="Close" onClick={onClose}>
          <svg width="16" height="16" viewBox="0 0 16 16" aria-hidden>
            <path d="M4 4l8 8M12 4l-8 8" stroke="currentColor" strokeWidth="1.5" />
          </svg>
        </button>
      </header>
      <div className="drawer__files">
        {FILES.map((file) => (
          <CodeFile key={file.name} {...file} />
        ))}
      </div>
    </dialog>
  )
}

function CodeFile({ name, environment, code }: { name: string; environment: string; code: string }) {
  const [copied, setCopied] = useState<boolean>()
  async function copy() {
    try {
      await navigator.clipboard.writeText(code)
      setCopied(true)
    } catch {
      setCopied(false)
    }
  }
  return (
    <section className="code-file">
      <header className="code-file__header">
        <span className="code-file__name">{name}</span>
        {environment}
        <button type="button" className="button button--ghost" onClick={copy}>
          {copied === undefined ? 'Copy' : copied ? 'Copied' : 'Copy failed'}
        </button>
      </header>
      <pre className="code">
        {linesOf(code).map(({ indent, tokens }, i) => (
          // A long line wraps under its own indentation.
          <code key={i} className="code__line" style={{ paddingLeft: `${indent + 2}ch` }}>
            {tokens.map(({ text, className }, j) => (
              <span key={j} className={className}>
                {text}
              </span>
            ))}
          </code>
        ))}
      </pre>
    </section>
  )
}

type Token = { text: string; className: string | undefined }

/** The code's lines, each as its indentation and its highlighted tokens. */
function linesOf(code: string): { indent: number; tokens: Token[] }[] {
  const tokens: Token[] = []
  let last = 0
  for (const match of code.matchAll(TOKENS)) {
    tokens.push({ text: code.slice(last, match.index), className: undefined })
    const group = match.slice(1).findIndex((value) => value !== undefined)
    tokens.push({ text: match[0], className: `token-${TOKEN_CLASSES[group]}` })
    last = match.index + match[0].length
  }
  tokens.push({ text: code.slice(last), className: undefined })
  const lines: Token[][] = [[]]
  for (const { text, className } of tokens) {
    text.split('\n').forEach((piece, i) => {
      if (i > 0) lines.push([])
      if (piece) lines.at(-1)!.push({ text: piece, className })
    })
  }
  return lines.map((line) => {
    const indent = line[0]?.text.match(LEADING_INDENT)![0].length ?? 0
    if (indent) line[0] = { ...line[0]!, text: line[0]!.text.slice(indent) }
    return { indent, tokens: line }
  })
}
