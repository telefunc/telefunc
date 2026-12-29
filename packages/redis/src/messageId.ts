export { MessageSender, OutgoingMessage, decodeMessageId, isSameId, nameOf, NO_MESSAGE, MESSAGE_ID_BYTES }
export type { MessageId }

/** One message: its sender, a connection to Redis, and its number among all that one sent,
 *  0 for no message. `again`: a try before the one that brought it may have run. */
type MessageId = { sender: bigint; count: number; again: boolean }

const NO_MESSAGE: MessageId = { sender: BigInt(0), count: 0, again: false }

const SENDER_BYTES = 8
const COUNT_BYTES = 6
/** An id's bytes: the sender, then the count, whose highest bit is `again`. */
const MESSAGE_ID_BYTES = SENDER_BYTES + COUNT_BYTES
const AGAIN = 2 ** 47

/** A connection to Redis as the sender of its messages. */
class MessageSender {
  // Random, as two must never be taken for one.
  readonly name = crypto.getRandomValues(Buffer.alloc(SENDER_BYTES))
  sent = 0
}

/**
 * A message on its way to Redis. It is numbered as it is written to a connection, and Redis
 * runs what a connection brings in order: so on a lane a sender's numbers go up with the
 * places, and who got one has a copy where a number isn't higher. A try that surely didn't
 * run gives its number up, as later messages may have run meanwhile.
 */
class OutgoingMessage {
  /** The bytes a request sends. */
  readonly id = Buffer.allocUnsafe(MESSAGE_ID_BYTES)
  private again = false

  /** `lossy`: where a Cluster doesn't take it, it isn't sent again. */
  constructor(readonly lossy: boolean) {}

  /** Numbers it for a try. */
  sentBy(sender: MessageSender): void {
    if (this.again) return
    this.id.set(sender.name)
    this.id.writeUIntBE(++sender.sent, SENDER_BYTES, COUNT_BYTES)
  }

  /** Its last try may have run: every later one has the same number. */
  mayHaveRun(): void {
    if (this.again) return
    this.again = true
    this.id.writeUIntBE(AGAIN + this.id.readUIntBE(SENDER_BYTES, COUNT_BYTES), SENDER_BYTES, COUNT_BYTES)
  }

  /** The ids Redis can keep it under, once it may have run: its first try's, and a later one's. */
  keptIds(): [first: Buffer, later: Buffer] {
    const first = Buffer.from(this.id)
    first.writeUIntBE(this.id.readUIntBE(SENDER_BYTES, COUNT_BYTES) - AGAIN, SENDER_BYTES, COUNT_BYTES)
    return [first, this.id]
  }
}

function decodeMessageId(bytes: Buffer, at: number): MessageId {
  const sender = bytes.readBigUInt64BE(at)
  const count = bytes.readUIntBE(at + SENDER_BYTES, COUNT_BYTES)
  if (count >= AGAIN) return { sender, count: count - AGAIN, again: true }
  return { sender, count, again: false }
}

/** The message's name, whichever try brought it. */
function nameOf({ sender, count }: MessageId): string {
  return `${sender}:${count}`
}

/** Whether both are of one commit: a message sent again can have two. */
function isSameId(a: MessageId, b: MessageId): boolean {
  return a.count === b.count && a.sender === b.sender && a.again === b.again
}
