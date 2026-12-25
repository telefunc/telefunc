export { DOC_PREFIX }
export type { DocContract }

import type { TypeContract } from 'telefunc/client'
import type * as Y from 'yjs'

const DOC_PREFIX = '!TelefuncYDoc:'

type DocContract = TypeContract<
  Y.Doc,
  Y.Doc,
  { channelId: string; guid: string; update: Uint8Array; maxFrameBytes?: number }
>
