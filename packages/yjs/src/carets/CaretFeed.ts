export { CaretFeed }

import type { ParticipantMeta } from '@telefunc/room'
import { caretsMessage } from '../shared/syncMessages.js'
import type { Caret, NamedCaret } from './carets.js'

type Page = {
  mayRead: () => Promise<boolean>
  /** Resolves once the page can take the next message. */
  send: (message: Uint8Array) => Promise<void>
  /** The `meta` of a participant, whom this server may not know yet. */
  metaOf: (me: string) => ParticipantMeta | undefined
}

/** What a page is told of the carets of others, from when it shows them. One message at a time: a caret that moves
 *  meanwhile is sent once, where it is then. */
class CaretFeed {
  private hasStarted = false
  private isSending = false
  private readonly unsent = new Map<string, Caret>()
  /** What the page was told last of each participant. */
  private readonly told = new Map<string, { caret: Caret; meta: ParticipantMeta }>()

  constructor(private readonly page: Page) {}

  start(): void {
    this.hasStarted = true
  }

  send(carets: Caret[]): void {
    if (!this.hasStarted) return
    for (const caret of carets) if (this.isNews(caret)) this.unsent.set(caret[0], caret)
    if (this.unsent.size > 0 && !this.isSending) void this.sendUnsent()
  }

  private isNews(caret: Caret): boolean {
    const [me, , state] = caret
    if (state === null) return true
    const meta = this.page.metaOf(me)
    // Told once their name is known
    if (!meta) return false
    const told = this.told.get(me)
    return told?.caret !== caret || told.meta !== meta
  }

  private async sendUnsent(): Promise<void> {
    this.isSending = true
    while (this.unsent.size > 0 && (await this.page.mayRead())) {
      const carets = [...this.unsent.values()].map((caret) => this.named(caret))
      this.unsent.clear()
      await this.page.send(caretsMessage(carets))
    }
    this.isSending = false
  }

  private named(caret: Caret): NamedCaret {
    const [me, clientID, state] = caret
    const meta = this.page.metaOf(me)
    const told = this.told.get(me)
    if (state === null || !meta) {
      this.told.delete(me)
      return [me, clientID, null]
    }
    this.told.set(me, { caret, meta })
    if (told?.meta === meta) return caret
    return [...caret, meta]
  }
}
