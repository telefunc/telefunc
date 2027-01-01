export { runCode }
export type { SandboxEvent }

import equalSource from 'fast-deep-equal/es6/index.js?raw'
import inspectSource from 'loupe/loupe.js?raw'
import { transform } from 'sucrase'
import { LIMITS } from '../limits'
import type { Test } from '../problems'
import worker from './worker.js?raw'

type SandboxEvent =
  | { type: 'log'; text: string }
  | { type: 'result'; passed: boolean; text: string }
  | { type: 'crash'; text: string }
  | { type: 'end' }

/** Runs TypeScript that this page doesn't trust, then its tests, and returns how to stop it. */
function runCode(source: string, tests: Test[], onEvent: (event: SandboxEvent) => void): () => void {
  const { code } = transform(source, { transforms: ['typescript', 'imports'] })
  const { port1, port2 } = new MessageChannel()
  port1.onmessage = ({ data }) => onEvent(data)

  const message = { worker, job: { code, tests, limits: LIMITS, equalSource, inspectSource } }
  const frame = document.createElement('iframe')
  // Without `allow-same-origin`, the browser gives the frame an origin of its own.
  frame.setAttribute('sandbox', 'allow-scripts')
  frame.src = '/sandbox'
  frame.hidden = true
  frame.onload = () => frame.contentWindow?.postMessage(message, '*', [port2])
  document.documentElement.appendChild(frame)

  // Removing the frame ends its worker too, even in the middle of `while (true) {}`.
  return () => {
    port1.close()
    frame.remove()
  }
}
