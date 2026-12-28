export { KeepBudget }
export type { Keep }

/** How Redis keeps a message for the servers that miss it: for at least `ms`, in a list of at most `listBytes`,
 *  0 where it isn't kept. */
type Keep = { ms: number; listBytes: number }

/** What a message takes beside its payload, at most: its place, its ordering and its ids. */
const FRAME_BYTES = 40
const KEPT: Keep = { ms: 60_000, listBytes: 2 * 1024 * 1024 }

class KeepBudget {
  /** How a message with `payloadBytes` is kept. */
  keep(payloadBytes: number): Keep {
    if (payloadBytes + FRAME_BYTES > KEPT.listBytes) return { ...KEPT, listBytes: 0 }
    return KEPT
  }
}
