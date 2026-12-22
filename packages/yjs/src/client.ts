export { yjsExtension }

import { config } from 'telefunc/client'
import type { ClientReviverContext, ReviverType, TelefuncClientExtension } from 'telefunc/client'
import { getOrCreate, isObject, tetherWrapperTo, untether } from 'telefunc/__internal'
import * as Y from 'yjs'
import { Awareness } from 'y-protocols/awareness'
import {
  SERIALIZER_PREFIX_YAWARENESS,
  SERIALIZER_PREFIX_YDOC,
  fromBase64,
  getGlobalObject,
  wireChannelAwareness,
  wireChannelDoc,
  type AwarenessContract,
  type DocContract,
} from './shared.js'

const docsByResponse = getGlobalObject('revivedDocs', () => new WeakMap<object, Map<string, Y.Doc>>())

function mirrorMap<K, V>(map: Map<K, V>, getPeer: () => Map<K, V> | undefined): void {
  map.set = function (key: K, value: V) {
    Map.prototype.set.call(this, key, value)
    const peer = getPeer()
    if (peer) Map.prototype.set.call(peer, key, value)
    return this
  }
  map.delete = function (key: K) {
    const removed = Map.prototype.delete.call(this, key)
    const peer = getPeer()
    if (peer) Map.prototype.delete.call(peer, key)
    return removed
  }
  map.clear = function () {
    Map.prototype.clear.call(this)
    const peer = getPeer()
    if (peer) Map.prototype.clear.call(peer)
  }
}

// One response reviving `{ doc, awareness }` shares the same `Y.Doc` regardless of property order.
function getOrCreateRevivedDoc(context: ClientReviverContext, docKey: string, guid: string): Y.Doc {
  let map = docsByResponse.get(context)
  if (!map) {
    map = new Map<string, Y.Doc>()
    docsByResponse.set(context, map)
  }
  return getOrCreate(map, docKey, () => new Y.Doc({ guid }))
}

// === Server→client revivers ===

const docReviver: ReviverType<DocContract, ClientReviverContext> = {
  prefix: SERIALIZER_PREFIX_YDOC,
  revive(metadata, context) {
    const channel = context.createChannel({ channelId: metadata.channelId, ack: false })
    const doc = getOrCreateRevivedDoc(context, metadata.docKey, metadata.guid)
    if (metadata.initialState) Y.applyUpdate(doc, fromBase64(metadata.initialState), 'remote')
    const wire = wireChannelDoc(doc, channel, Boolean(metadata.readOnly))
    return { value: doc, close: wire.close, abort: wire.abort, onEnd: wire.onEnd }
  },
}

const awarenessReviver: ReviverType<AwarenessContract, ClientReviverContext> = {
  prefix: SERIALIZER_PREFIX_YAWARENESS,
  revive(metadata, context) {
    const channel = context.createChannel({ channelId: metadata.channelId, ack: false })
    const doc = getOrCreateRevivedDoc(context, metadata.docKey, metadata.guid)
    const awareness = new Awareness(doc)
    // Keeping only the Awareness wrapper must keep its paired Y.Doc wrapper synced.
    tetherWrapperTo(awareness, doc)
    // Expose `getStates()` as a weakly cached real Map mirrored both ways with `awareness.states` so `structuredClone()` and direct Map mutations match native y-protocols while dropping the view still allows GC despite y-protocols' 3s timer.
    let statesViewRef: WeakRef<Map<number, Record<string, any>>> | undefined
    mirrorMap(awareness.states, () => statesViewRef?.deref())
    awareness.getStates = () => {
      let view = statesViewRef?.deref()
      if (!view) {
        view = new Map(awareness.states)
        mirrorMap(view, () => awareness.states)
        statesViewRef = new WeakRef(view)
      }
      return view
    }
    const origGetLocalState = awareness.getLocalState.bind(awareness)
    awareness.getLocalState = () => {
      const state = origGetLocalState()
      if (isObject(state)) untether(state)
      return state
    }
    if (metadata.localState !== undefined) {
      awareness.setLocalState(metadata.localState)
      // Preserve server-seeded `user` when TipTap CollaborationCaret mounts with its exact blank default `{ name: null, color: null }`.
      const origSetField = awareness.setLocalStateField.bind(awareness)
      awareness.setLocalStateField = (field: string, value: any) => {
        if (
          field === 'user' &&
          isObject(value) &&
          value.name === null &&
          value.color === null &&
          Object.keys(value).length === 2 &&
          awareness.getLocalState()?.user
        ) {
          return
        }
        origSetField(field, value)
      }
    }
    const wire = wireChannelAwareness(awareness, channel)
    return { value: awareness, close: wire.close, abort: wire.abort, onEnd: wire.onEnd }
  },
}

// === Extension registration ===

const yjsExtension = {
  name: '@telefunc/yjs',
  responseTypes: [awarenessReviver, docReviver],
} satisfies TelefuncClientExtension

config.extensions.push(yjsExtension)
