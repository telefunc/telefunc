export { WaitingBytes }

import { getBroadcastConfig } from '../../node/server/serverConfig.js'

// One message can always wait alone, however large it is.
class WaitingBytes {
  // A waiting send's promises and callbacks, measured and rounded up.
  static readonly overhead = 8 * 1024
  private held = 0

  tryHold(bytes: number): boolean {
    if (this.held && this.held + bytes > getBroadcastConfig().maxMemory) return false
    this.held += bytes
    return true
  }

  release(bytes: number): void {
    this.held -= bytes
  }
}
