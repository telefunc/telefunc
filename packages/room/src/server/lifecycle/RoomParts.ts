export { RoomParts }

import type { PartRecord } from '../../shared/protocol.js'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import type { ReplicaLease } from './ReplicaLease.js'
import type { PartEnd, RoomPart } from './RoomPart.js'
assertIsNotBrowser()

/** The parts of a room that are open here, or that the store may still say are hosted here. */
class RoomParts {
  private readonly open = new Map<string, RoomPart>()
  /** What keeps the room open for them all, as a page's view does. */
  private view: { readonly id: string } | null = null

  constructor(private readonly replicaLease: ReplicaLease) {}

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
    this.replicaLease.hostView(this.view)
  }

  /** Returns whether it was there: a later one of the name may have taken its place. */
  remove(part: RoomPart): boolean {
    if (this.open.get(part.name) !== part) return false
    this.open.delete(part.name)
    if (!this.isAnyOpen && this.view !== null) {
      void this.replicaLease.dropView(this.view)
      this.view = null
    }
    return true
  }

  told(name: string, record: PartRecord): void {
    this.open.get(name)?.told(record)
  }

  /** Resolves once the host of the part `name`, or of each part open here, has what this server made of it. */
  async handIn(name?: string): Promise<void> {
    const parts = [...this.open.values()].filter((part) => name === undefined || part.name === name)
    await Promise.all(parts.map((part) => part.handIn()))
  }

  memberLeft(id: string): void {
    for (const part of this.open.values()) part.memberLeft(id)
  }

  rewound(): void {
    for (const part of this.open.values()) part.rewound()
  }

  endAs(cause: PartEnd): void {
    for (const part of [...this.open.values()]) part.endAs(cause)
  }
}
