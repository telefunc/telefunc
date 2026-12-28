export { Doc }

import { Abort } from 'telefunc'
import { AppStore, STORE, type DocStore } from './AppStore.js'
import { DocLife } from './DocLife.js'
import { OtherServers } from './OtherServers.js'
import { PageDoc } from './PageDoc.js'
import { ServerDoc } from './ServerDoc.js'

/** A Yjs doc that a telefunction can return: every page and server that has a doc of the same `id` open shares it. */
class Doc extends PageDoc {
  /** @internal */
  [STORE]?: AppStore

  /** Opens a doc that your app stores: `load` runs as a server opens it, `save` about two seconds after an edit and as
   *  the last page leaves. */
  static async open(id: string, store: DocStore): Promise<Doc> {
    const doc = new Doc(id)
    doc[STORE] = new AppStore(store)
    const serverDoc = ServerDoc.of(doc)
    await serverDoc.opening
    if (serverDoc.isClosed) throw Abort()
    return doc
  }

  /** Closes a doc for everyone who has it open. Await it before you delete the doc: `save` doesn't run after it. */
  static async close(id: string): Promise<void> {
    const life = await DocLife.close(id)
    await OtherServers.tellClosed(id)
    await DocLife.endOnceSaved(life)
  }
}
