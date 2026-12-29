export { DOC_PREFIX, SERVER_FELL_BEHIND }
export type { DocContract, Edits }

import type { TypeContract } from 'telefunc/client'
import type * as Y from 'yjs'

const DOC_PREFIX = '!TelefuncYDoc:'

/** The abort value where a page and its server can't be kept in step. The page may still open the doc again. */
const SERVER_FELL_BEHIND = '[@telefunc/yjs] The server could not keep the doc in step with the page'

/** What becomes of the page's edits: the server applies them, asks the `edit` rule about each, or takes none. */
type Edits = 'applied' | 'asked' | 'refused'

/** `name`: the doc's, in the room `roomId`. */
type DocContract = TypeContract<
  Y.Doc,
  Y.Doc,
  { channelId: string; roomId: string; name: string; update: Uint8Array; edits: Edits; maxFrameBytes: number }
>
