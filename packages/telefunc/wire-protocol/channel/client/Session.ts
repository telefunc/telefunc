export { Session, getPageSession }
export type { ClientSessions }

import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { GcRegistry, getGcRegistry } from '../../../utils/GcRegistry.js'
import { randomUuid } from '../../../utils/randomUuid.js'
import { WIRE_VERSION } from '../../constants.js'
import { setUrlParams } from '../../wire/setUrlParams.js'
import { MacrotaskYield } from '../../flowControl/macrotaskYield.js'
import type { ClientConnection, DueWant, MuxChannel } from './ClientConnection.js'

type ClientSessions = WeakMap<typeof globalThis.fetch, Map<string, Session>>

class Session {
  readonly token = typeof globalThis.crypto?.getRandomValues === 'function' ? randomUuid() : undefined
  home: string | null = null
  readonly wanting = new Set<MuxChannel>()
  private readonly wantsDue = new Set<DueWant>()
  private wantsDueScheduled = false
  readonly connections = new Map<string, ClientConnection>()
  private idleCallbacks?: Set<() => void>
  private registry?: GcRegistry
  private scheduler?: MacrotaskYield
  private calls = 0

  constructor(
    readonly isolated: boolean,
    private readonly evict?: () => void,
  ) {}

  get gcRegistry(): GcRegistry {
    return (this.registry ??= this.isolated ? new GcRegistry() : getGcRegistry())
  }

  get yieldScheduler(): MacrotaskYield | undefined {
    if (this.isolated) return (this.scheduler ??= new MacrotaskYield())
  }

  getSessionUrl(endpoint: string, wire = false): string {
    const params: Record<string, string> = {}
    if (this.token) params.session = this.token
    if (this.home !== null) params.home = this.home
    if (wire) params.wire = String(WIRE_VERSION)
    return setUrlParams(endpoint, params)
  }

  scheduleWantDue(channel: DueWant): void {
    this.wantsDue.add(channel)
    if (this.wantsDueScheduled) return
    this.wantsDueScheduled = true
    queueMicrotask(() => this.declareWantsDue())
  }

  declareWantsDue(): void {
    if (this.wantsDue.size === 0) {
      this.wantsDueScheduled = false
      return
    }
    const due = [...this.wantsDue]
    this.wantsDue.clear()
    this.wantsDueScheduled = false
    for (const channel of due) channel._declareWant()
  }

  startCall(): void {
    this.calls++
  }

  finishCall(): void {
    this.calls--
    this.evictIfIdle()
  }

  onIdle(callback: () => void): () => void {
    const callbacks = (this.idleCallbacks ??= new Set())
    callbacks.add(callback)
    return () => {
      callbacks.delete(callback)
    }
  }

  evictIfIdle(): void {
    if (this.calls !== 0 || this.connections.size !== 0) return
    if (this.isolated) {
      const callbacks = this.idleCallbacks
      this.idleCallbacks = undefined
      if (callbacks) for (const callback of callbacks) callback()
    }
    this.scheduler?.dispose()
    this.evict?.()
  }
}

function getPageSession(telefuncUrl: string): Session {
  const { sessions } = getGlobalObject('channel/client/Session.ts', () => ({ sessions: new Map<string, Session>() }))
  let session = sessions.get(telefuncUrl)
  if (!session) {
    session = new Session(false)
    sessions.set(telefuncUrl, session)
  }
  return session
}
