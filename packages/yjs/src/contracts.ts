export { DOC_PREFIX }
export type { DocContract, Edits }

import type { TypeContract } from 'telefunc/client'
import type * as Y from 'yjs'

const DOC_PREFIX = '!TelefuncYDoc:'

/** What becomes of the page's edits: the server applies them, asks the `edit` rule about each, or takes none. */
type Edits = 'applied' | 'asked' | 'refused'

type DocContract = TypeContract<
  Y.Doc,
  Y.Doc,
  { channelId: string; guid: string; update: Uint8Array; edits: Edits; maxFrameBytes?: number }
>
