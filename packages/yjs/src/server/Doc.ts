export { Doc, HOME, PERMISSIONS }

import { closePart, roomIncarnationOf } from '@telefunc/room/__internal/server'
import type { Room } from '@telefunc/room'
import { Abort } from 'telefunc'
import { handleCallbackBug } from 'telefunc/__internal'
import type * as Y from 'yjs'
import { PageDoc } from '../page/PageDoc.js'
import { assertUsage } from '../shared/assertUsage.js'
import { AppStore, type DocStore } from '../storage/AppStore.js'
import { HeldDocs } from './HeldDocs.js'
import type { DocPermissions } from './permissions.js'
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
const PERMISSIONS: unique symbol = Symbol.for('telefunc.yjs.permissions')

/** A Yjs doc that a telefunction can return: every page and server that opens the same `name` in the same room shares
 *  it. */
class Doc extends PageDoc {
  /** @internal */
  readonly [HOME]: DocHome;
  /** @internal `null` until `Doc.allow()` is called. */
  [PERMISSIONS]: DocPermissions | null = null

  /** @internal */
  constructor(roomId: string, home: DocHome) {
    super(roomId, JSON.stringify([roomId, home.name, home.closes]))
    this[HOME] = home
    this.on('update', (update: Uint8Array, origin: unknown) => {
      if (origin !== HeldDocs) ServerDoc.resume(home, this, update)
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
    const home: DocHome = { room, inc, name, store, closes: null }
    const serverDoc = ServerDoc.of(home)
    await serverDoc.opening
    if (serverDoc.hasEnded || serverDoc.closes === null) throw Abort()
    home.closes = serverDoc.closes
    const doc = new Doc(id, home)
    serverDoc.include(doc)
    return doc
  }

  /** Says what the page you return `doc` to may do. Call it before you return `doc`. */
  static allow(doc: Doc, { edit, read }: DocPermissions): void {
    assertUsage(
      edit === undefined || typeof edit === 'boolean' || typeof edit === 'function',
      'Doc.allow() edit should be a boolean or a function',
    )
    assertUsage(read === undefined || typeof read === 'function', 'Doc.allow() read should be a function')
    assertUsage(
      !doc[PERMISSIONS],
      'Call Doc.allow() once, before you return the doc: call Doc.open() in each call of your telefunction',
    )
    doc[PERMISSIONS] = { edit, read }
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
