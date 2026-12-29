export { RoomParts }

import type { PartRecord } from '../../shared/protocol.js'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import { partCellKey } from '../store/cells.js'
import { partRecordIn } from '../store/part.js'
import type { RoomHosting } from './RoomHosting.js'
import type { RoomPart } from './RoomPart.js'
assertIsNotBrowser()

/** The parts of a room that are open here. */
class RoomParts {
  private readonly open = new Map<string, RoomPart>()
  /** What keeps the room open for them all, as a page's view does. */
  private view: { readonly id: string } | null = null

  constructor(private readonly hosting: RoomHosting) {}

  get isAnyOpen(): boolean {
    return this.open.size > 0
  }

  /** What a check-in asks about them. */
  get cellKeys(): string[] {
    return Array.from(this.open.keys(), partCellKey)
  }

  add(part: RoomPart): void {
    this.open.set(part.name, part)
    if (this.view !== null) return
    this.view = { id: crypto.randomUUID() }
    this.hosting.hostView(this.view)
  }

  remove(part: RoomPart): void {
    // A later one of the name may have taken its place
    if (this.open.get(part.name) === part) this.open.delete(part.name)
    if (this.isAnyOpen || this.view === null) return
    void this.hosting.dropView(this.view)
    this.view = null
  }

  told(name: string, record: PartRecord): void {
    this.open.get(name)?.told(record)
  }

  memberLeft(id: string): void {
    for (const part of this.open.values()) part.memberLeft(id)
  }

  checkedIn(cells: ReadonlyMap<string, Uint8Array>): void {
    for (const [name, part] of [...this.open]) {
      const raw = cells.get(partCellKey(name))
      if (raw !== undefined) part.told(partRecordIn(raw))
    }
  }

  rewound(): void {
    for (const part of this.open.values()) part.rewound()
  }

  roomClosed(): void {
    for (const part of [...this.open.values()]) part.roomClosed()
  }
}
