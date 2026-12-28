export { MemberMeta, changedFields, mergeAttributes, sameValue, wholeUpdate }
export type { MetaRewinds, MetaWrite }

import { stringify } from '@brillout/json-serializer/stringify'
import { freezeMeta } from './freezeMeta.js'
import type { MemberMetaUpdate, MemberRequest, WholeMemberUpdate } from './protocol.js'
import type { ParticipantMeta } from '../types.js'

/** How many times a failover rewound a room's meta seqs. Each member's
 *  meta sharing it reads its seq as forgotten after one, so a rewind costs
 *  the same at any member count. */
type MetaRewinds = { count: number }
const NEVER_REWOUND: MetaRewinds = Object.freeze({ count: 0 })

/** A whole meta, or a merge of `attrs` (see `mergeAttributes`). */
type MetaWrite = Extract<MemberRequest, { __r: 'req-set-meta' | 'req-update-meta' }>

type MemberMetaOptions = {
  meta: ParticipantMeta
  seq: number
  rewinds?: MetaRewinds
  connected?: boolean
}

/** A member's meta and connection as a view keeps them: its updates apply in `seq` order,
 *  a merge in the keys it changes, and the object is built when read. What it is given is
 *  owned already, as an API argument copied or a frame or record decoded. */
class MemberMeta {
  private _object: ParticipantMeta
  /** The values merges set since `_object` was built, by key; a key `_object` lacks
   *  goes after its keys, in this order. */
  private setKeys: Map<string, unknown> | null = null
  /** The keys of `_object` merges removed since it was built; one set again goes after its keys. */
  private removedKeys: Set<string> | null = null
  private _seq: number
  private readonly rewinds: MetaRewinds
  private rewindsSeen: number
  private _connected: boolean

  constructor({ meta, seq, rewinds = NEVER_REWOUND, connected = true }: MemberMetaOptions) {
    this._connected = connected
    this._object = freezeMeta(meta)
    this._seq = seq
    this.rewinds = rewinds
    this.rewindsSeen = rewinds.count
  }

  /** -1 after a rewind until the next whole meta. */
  get seq(): number {
    if (this.rewindsSeen !== this.rewinds.count) return -1
    return this._seq
  }

  get connected(): boolean {
    return this._connected
  }

  get object(): ParticipantMeta {
    if (this.setKeys !== null || this.removedKeys !== null) this.fold()
    return this._object
  }

  private fold(): void {
    const next: ParticipantMeta = { ...this._object }
    for (const key of this.removedKeys ?? []) delete next[key]
    for (const [key, value] of this.setKeys ?? []) setKey(next, key, value)
    this.setKeys = null
    this.removedKeys = null
    // Merges that undid one another leave the object, as readers tell a change by identity.
    if (!sameValue(next, this._object)) this._object = freezeMeta(next)
  }

  /** Whether `write` leaves the meta another value. */
  changedBy(write: MetaWrite): boolean {
    if (write.__r === 'req-set-meta') return !sameValue(write.meta, this.object)
    return this.attrsChangedBy(write.attrs)
  }

  private attrsChangedBy(attrs: ParticipantMeta): boolean {
    return Object.entries(attrs).some(([key, value]) => {
      if (this.setKeys?.has(key)) {
        return value === undefined || !sameValue(value, this.setKeys.get(key))
      }
      const held = Object.hasOwn(this._object, key) && !this.removedKeys?.has(key)
      if (!held) return value !== undefined
      return value === undefined || !sameValue(value, this._object[key])
    })
  }

  /** Whether a sender's stamp at `seq` is newer. None is while the seq is forgotten: a
   *  stamp from before a failover may carry a write it lost. */
  newerStamp(seq: number): boolean {
    const current = this.seq
    return current >= 0 && seq > current
  }

  /** `gap` for a change past the next seq: an update before it never
   *  arrived. `unchanged` for one that leaves the meta and the connection as
   *  they were, whose seq still applies. */
  apply(update: MemberMetaUpdate): 'changed' | 'unchanged' | 'stale' | 'gap' {
    const seq = this.seq
    if (update.seq <= seq) return 'stale'
    let changed: boolean
    if (update.meta !== undefined) {
      const metaChanged = !sameValue(update.meta, this.object)
      if (metaChanged) this._object = freezeMeta(update.meta)
      const connected = update.disconnected !== true
      changed = metaChanged || connected !== this._connected
      this._connected = connected
    } else if (update.seq > seq + 1) {
      return 'gap'
    } else if (update.connected !== undefined) {
      changed = update.connected !== this._connected
      this._connected = update.connected
    } else {
      changed = this.attrsChangedBy(update.attrs)
      if (changed) this.merge(update.attrs)
    }
    this._seq = update.seq
    this.rewindsSeen = this.rewinds.count
    if (changed) return 'changed'
    return 'unchanged'
  }

  private merge(attrs: ParticipantMeta): void {
    for (const [key, value] of Object.entries(attrs)) {
      if (value === undefined) {
        this.setKeys?.delete(key)
        if (Object.hasOwn(this._object, key)) (this.removedKeys ??= new Set()).add(key)
      } else {
        ;(this.setKeys ??= new Map()).set(key, value)
      }
    }
  }
}

/** Two values are one when they serialize the same: two objects with their
 *  keys in another order are two. */
function sameValue(a: unknown, b: unknown): boolean {
  return stringify(a) === stringify(b)
}

/** The fields of `next` that `meta` has no or another value for. */
function changedFields(meta: ParticipantMeta, next: ParticipantMeta): ParticipantMeta {
  return Object.fromEntries(Object.entries(next).filter(([key, value]) => !sameValue(value, meta[key])))
}

/** `meta` with `attrs` merged in per key, as a new object (the `updateMeta()` semantics). A
 *  value of `undefined` deletes its key (the serializer preserves `undefined` on the wire). */
function mergeAttributes(meta: ParticipantMeta, attrs: ParticipantMeta): ParticipantMeta {
  const next: ParticipantMeta = { ...meta }
  for (const [key, value] of Object.entries(attrs)) {
    if (value === undefined) delete next[key]
    else setKey(next, key, value)
  }
  return freezeMeta(next)
}

/** A member's whole meta and connection at `seq`, as a roster or a stamp carries them. */
function wholeUpdate(seq: number, meta: ParticipantMeta, disconnected: boolean): WholeMemberUpdate {
  const update: WholeMemberUpdate = { seq, meta }
  if (disconnected) update.disconnected = true
  return update
}

/** A key already there keeps its place; `__proto__` is a key like any other. */
function setKey(target: ParticipantMeta, key: string, value: unknown): void {
  Object.defineProperty(target, key, {
    value,
    enumerable: true,
    configurable: true,
    writable: true,
  })
}
