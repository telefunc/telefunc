export { Doc, HOME }

import { closePart, roomIncarnationOf } from '@telefunc/room/__internal/server'
import type { Room } from '@telefunc/room'
import { Abort } from 'telefunc'
import { handleCallbackBug } from 'telefunc/__internal'
import type * as Y from 'yjs'
import { AppStore, type DocStore } from '../storage/AppStore.js'
import { HeldDocs } from './HeldDocs.js'
import { PageDoc } from '../page/PageDoc.js'
import { assertUsage } from '../shared/permissions.js'
import { ServerDoc, type DocHome } from './ServerDoc.js'

type DocName = {
  /** The room of the people who have the doc open: always the same one for a doc. */
  room: Room<any, any, any, any>
  /** Tells the doc from others in the room. */
  name: string
}
/** Without `load` and `save`, the doc is gone once nobody has it open. */
type OpenDoc = DocName & (DocStore | { load?: undefined; save?: undefined })

// On the doc itself, as an app and a library of its may each load a copy of this package
const HOME: unique symbol = Symbol.for('telefunc.yjs.home')

/** A Yjs doc that a telefunction can return: every page and server that opens the same `name` in the same room shares
 *  it. */
class Doc extends PageDoc {
  /** @internal */
  readonly [HOME]: DocHome

  /** @internal */
  constructor(roomId: string, home: DocHome) {
    super(roomId, home.name)
    this[HOME] = home
    this.on('update', (update: Uint8Array, origin: unknown) => {
      if (origin !== HeldDocs) ServerDoc.of(home, this).apply(update, this)
    })
  }

  protected override report(error: unknown): void {
    handleCallbackBug(error)
  }

  /** Opens a doc of `room`. `load` runs as a server opens it and before each save, `save` about two seconds after an
   *  edit and as the last page leaves. */
  static async open(options: OpenDoc): Promise<Doc> {
    const { room, name } = options
    assertName(name)
    const { id, inc } = await roomIncarnationOf(room)
    let store: AppStore | null = null
    if (options.load || options.save) store = new AppStore(options)
    const doc = new Doc(id, { room, inc, name, store })
    const serverDoc = ServerDoc.of(doc[HOME], doc)
    await serverDoc.opening
    if (serverDoc.hasEnded) throw Abort()
    return doc
  }

  /** Closes a doc for everyone who has it open. Await it before you delete the doc: `save` doesn't run after it. */
  static async close({ room, name }: DocName): Promise<void> {
    assertName(name)
    await closePart(room, name)
  }
}

function assertName(name: unknown): void {
  assertUsage(typeof name === 'string' && name !== '', '`name` should be a non-empty string')
}
