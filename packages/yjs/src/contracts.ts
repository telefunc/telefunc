export { DOC_PREFIX, AWARENESS_PREFIX }
export type { DocContract, AwarenessContract, AwarenessPresence }

import type { TypeContract } from 'telefunc/client'
import type { Awareness } from 'y-protocols/awareness'
import type * as Y from 'yjs'

const DOC_PREFIX = '!TelefuncYDoc:'
const AWARENESS_PREFIX = '!TelefuncYAwareness:'

type DocContract = TypeContract<Y.Doc, Y.Doc, { channelId: string; guid: string; update: Uint8Array }>

/** A browser's awareness state, as its Room presence: `update` is what `encodeAwarenessUpdate()` returns for it. */
type AwarenessPresence = { clientID: number; update: Uint8Array }

type AwarenessContract<AwarenessRoom> = TypeContract<
  Awareness,
  Awareness,
  { doc: Y.Doc; state: Record<string, unknown> | null; room: AwarenessRoom }
>
