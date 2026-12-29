export { RoomParts }

import type { PartRecord } from '../../shared/protocol.js'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import type { RoomHosting } from './RoomHosting.js'
import type { RoomPart } from './RoomPart.js'
assertIsNotBrowser()

/** The parts of a room that are open here, or that the store may still say are hosted here. */
class RoomParts {
  private readonly open = new Map<string, RoomPart>()
  /** What keeps the room open for them all, as a page's view does. */
  private view: { readonly id: string } | null = null

  constructor(private readonly hosting: RoomHosting) {}

  get isAnyOpen(): boolean {
    return this.open.size > 0
  }

  /** Those that a check-in asks for. */
  get known(): RoomPart[] {
    return [...this.open.values()].filter(({ isKnown }) => isKnown)
  }

  add(part: RoomPart): void {
    this.open.set(part.name, part)
    if (this.view !== null) return
    this.view = { id: crypto.randomUUID() }
    this.hosting.hostView(this.view)
  }

  /** Returns whether it was there: a later one of the name may have taken its place. */
  remove(part: RoomPart): boolean {
    if (this.open.get(part.name) !== part) return false
    this.open.delete(part.name)
    if (!this.isAnyOpen && this.view !== null) {
      void this.hosting.dropView(this.view)
      this.view = null
    }
    return true
  }

  told(name: string, record: PartRecord): void {
    this.open.get(name)?.told(record)
  }

  memberLeft(id: string): void {
    for (const part of this.open.values()) part.memberLeft(id)
  }

  rewound(): void {
    for (const part of this.open.values()) part.rewound()
  }

  /** This server's view of the room ended. */
  disconnected(): void {
    for (const part of [...this.open.values()]) part.failed()
  }

  roomClosed(): void {
    for (const part of [...this.open.values()]) part.roomClosed()
  }
}
