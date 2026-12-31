export { OrderedSends }

import { ChannelOverflowError, getBroadcastConfig } from 'telefunc/__internal'

// Steps run together. Only the start of each send waits for the preceding ones in its room.
class OrderedSends {
  private readonly turns = new Map<string, Promise<void>>()
  private waiting = 0

  async send<Done, Sent>(
    room: string,
    message: { bytes: number; step: () => Promise<Done>; send: (done: Done) => Promise<Sent> },
  ): Promise<Sent> {
    // Include the pending send's promises and callbacks.
    const bytes = message.bytes + 8192
    if (this.waiting > 0 && this.waiting + bytes > getBroadcastConfig().maxMemory) {
      throw new ChannelOverflowError('Waiting messages exceed config.broadcast.maxMemory. Await earlier sends.')
    }
    this.waiting += bytes
    let done: Done
    try {
      const step = message.step()
      const turn = settled(step, this.turns.get(room))
      this.turns.set(room, turn)
      await turn
      if (this.turns.get(room) === turn) this.turns.delete(room)
      done = await step
    } finally {
      this.waiting -= bytes
    }
    return message.send(done)
  }
}

// Resolves to nothing, as a busy room's turns would otherwise hold on to every earlier result.
async function settled(...promises: (Promise<unknown> | undefined)[]): Promise<void> {
  await Promise.allSettled(promises)
}
