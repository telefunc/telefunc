export { Doc, PERMISSIONS }
export type { DocHome }

import { closePart, roomIncarnationOf, type RoomOrId } from '@telefunc/room/__internal/server'
import type { Room } from '@telefunc/room'
import { Abort } from 'telefunc'
import { handleCallbackBug } from 'telefunc/__internal'
import { PageDoc } from '../page/PageDoc.js'
import { assertUsage } from '../shared/assertUsage.js'
import { AppStore, type DocStore } from '../storage/AppStore.js'
import { HeldDocs } from './HeldDocs.js'
import type { DocPermissions } from './permissions.js'
import { HOME, ServerDoc } from './ServerDoc.js'

type DocName = {
  /** The room of the people who have the doc open: always the same one for a doc. */
  room: Room<any, any, any, any>
  /** Tells the doc from others in the room. */
  name: string
}
/** Without `load` and `save`, the doc is gone once nobody has it open. */
type OpenDoc = DocName & (DocStore | { load?: undefined; save?: undefined })

/** Which doc, where it is stored and how often the room had closed it when the app opened it. */
type DocHome = DocName & {
  inc: string
  store: AppStore | null
  closes: number | null
  edits?: 'pending' | 'included' | Error
}

// On the doc itself, as an app and a library of its may each load a copy of this package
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
    super(roomId, JSON.stringify([roomId, home.name]))
    this[HOME] = home
    this.on('update', (update: Uint8Array, origin: unknown) => {
      if (origin === HeldDocs.origin) return
      home.edits = 'pending'
      ServerDoc.getOrCreate(home).edit(this, update)
    })
  }

  /** Closes this copy. On a server, waits for your edits to be saved if you passed `save`. If it throws, you can retry
   *  while the doc is open. If it closed and your edits may be lost, every call throws the error passed to `onClose`. */
  override async leave(): Promise<void> {
    await super.leave()
    const { edits } = this[HOME]
    if (edits instanceof Error) throw edits
  }

  protected override async disconnect(): Promise<void> {
    if (this[HOME].edits) await ServerDoc.saveBeforeLeave(this)
    if (!this.isClosed) this._close(null)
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
    const doc = new Doc(id, { room, inc, name, store, closes: null })
    const copy = ServerDoc.getOrCreate(doc[HOME])
    await copy.opening
    if (!copy.include(doc)) throw Abort()
    return doc
  }

  /** Says what the page you return `doc` to may do. Call it before you return `doc`.
   *  Throwing `Abort(reason)` in a rule closes everything the telefunction returned to that page. */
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

  /** Saves what isn't saved yet, and closes a doc for everyone who has it open. Throws if it can't be saved: it stays open
   *  then. `room` is its room or the room's ID. `save` doesn't run after it: await it before you delete what you
   *  stored. */
  static async close({ room, name }: { room: RoomOrId; name: string }): Promise<void> {
    assertName(name)
    await closePart(room, name)
  }
}

function assertName(name: unknown): void {
  assertUsage(typeof name === 'string' && name !== '', '`name` should be a non-empty string')
}
