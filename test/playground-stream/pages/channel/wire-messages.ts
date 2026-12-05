export { textMessage, binaryMessage, sendNumbered, tallyNumbered, Tally }
export type { TallyState, NumberedRun, Arrived }

import { sleep } from '../../sleep'

/** 16 KiB, so a few dozen messages are past what a replay buffer once kept of what was on the wire. */
const MESSAGE_BYTES = 16_384

function textMessage(n: number): string {
  return String(n).padEnd(MESSAGE_BYTES, '.')
}

function binaryMessage(n: number, bytes = MESSAGE_BYTES): Uint8Array {
  const message = new Uint8Array(bytes)
  new DataView(message.buffer).setUint32(0, n)
  return message
}

/** `count` numbered binary messages of `bytes` each that `from` sends, `every` ms apart, or each awaited where `every`
 *  is 0. */
type NumberedRun = { from: 'page' | 'server'; count: number; bytes: number; every: number }

/** What arrived of a `NumberedRun`: its tally, and its bytes. */
type Arrived = TallyState & { bytes: number }

async function sendNumbered(channel: { sendBinary(message: Uint8Array): Promise<unknown> }, run: NumberedRun) {
  for (let n = 0; n < run.count; n++) {
    if (run.every === 0) {
      await channel.sendBinary(binaryMessage(n, run.bytes))
      continue
    }
    void channel.sendBinary(binaryMessage(n, run.bytes))
    await sleep(run.every)
  }
}

/** Hands `done` what arrived once all `count` numbered binary messages did. */
function tallyNumbered(
  channel: { listenBinary(listener: (message: Uint8Array) => void): unknown },
  count: number,
  done: (arrived: Arrived) => void,
) {
  const tally = new Tally()
  let bytes = 0
  if (count === 0) done({ ...tally.state, bytes })
  channel.listenBinary((message) => {
    tally.binary(message)
    bytes += message.byteLength
    if (tally.state.binary === count) done({ ...tally.state, bytes })
  })
}

type TallyState = { text: number; binary: number; inOrder: boolean }

/** Counts the numbered messages that arrive, and whether each is the one after the last. `alternating`: the sender
 *  sends text n, then binary n, so each also comes right after the other kind's last. */
class Tally {
  readonly state: TallyState = { text: 0, binary: 0, inOrder: true }
  private readonly alternating: boolean

  constructor({ alternating = false } = {}) {
    this.alternating = alternating
  }

  /** Returns the message's number. */
  text(message: string): number {
    const n = Number.parseInt(message)
    if (n !== this.state.text || (this.alternating && this.state.binary !== n)) this.state.inOrder = false
    this.state.text++
    return n
  }

  binary(message: Uint8Array): void {
    const n = new DataView(message.buffer, message.byteOffset).getUint32(0)
    if (n !== this.state.binary || (this.alternating && this.state.text !== n + 1)) this.state.inOrder = false
    this.state.binary++
  }
}
