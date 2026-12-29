export { configUser as config }
export { getServerConfig }
export { getManifestConfig }
export { applyManifestConfig }
export { getServerExtensionTypes }
export { setAdapterLimits }
export { fixMaxFrameBytes, getMaxFrameBytes, getMaxMessageFrameBytes }
export { setRootFromVite }
export { getBroadcastConfig, getChannelConfig, enableWebSocket, isWebSocketEnabled, onBroadcastTransportChange }
export { getAllowedOrigins }
export { reconnectWindow }
export type { ConfigUser, ConfigResolved }

import { assert, assertUsage, assertWarning } from '../../utils/assert.js'
import { assertDuration } from '../../utils/assertDuration.js'
import { getGlobalObject } from '../../utils/getGlobalObject.js'
import { hasProp } from '../../utils/hasProp.js'
import { isObject } from '../../utils/isObject.js'
import { isPlainObject } from '../../utils/isPlainObject.js'
import type { TelefuncServerExtension } from './extensions.js'
import { registerShieldType } from './shield.js'
import { isTelefuncFilePath } from '../../utils/isTelefuncFilePath.js'
import { toPosixPath, pathIsAbsolute, assertPosixPath } from '../../utils/path.js'
import type { BroadcastTransport } from '../../wire-protocol/backend/TransportBroadcastDriver.js'
import {
  BROADCAST_KEPT_MAX_BYTES,
  BROADCAST_KEY_KEPT_MAX_BYTES,
  BROADCAST_RECONNECT_TIMEOUT_MS,
  CHANNEL_CONNECT_TTL_MS,
  CHANNEL_HOLD_MAX_BYTES,
  CHANNEL_IDLE_TIMEOUT_MS,
  CHANNEL_PING_INTERVAL_MIN_MS,
  CHANNEL_PING_INTERVAL_MS,
  CHANNEL_RECONNECT_INITIAL_DELAY_MS,
  CHANNEL_RECONNECT_TIMEOUT_MS,
  CREDIT_WINDOW_INITIAL_BYTES,
  DEFAULT_SERVER_CHANNEL_TRANSPORTS,
  DEFAULT_STREAM_TRANSPORT,
  parseStreamConfig,
  validateChannelTransports,
  SSE_FLUSH_THROTTLE_MS,
  SSE_POST_IDLE_FLUSH_DELAY_MS,
  type ChannelTransports,
  type StreamTransport,
  TIMER_DELAY_MAX_MS,
  CHANNEL_TRANSPORT,
  WIRE_MAX_RAW_FRAME_BYTES,
} from '../../wire-protocol/constants.js'
import {
  NOT_AN_ORIGIN,
  parseAllowedOrigin,
  type AllowedOrigin,
} from '../../wire-protocol/channel/server/allowedOrigin.js'
import { WIRE_MAX_CTRL_FRAME_BYTES } from '../../wire-protocol/wire/payloads.js'
import { PING_INTERVAL_MAX_MS, reconnectWindowOf } from '../../wire-protocol/wire/pingDeadline.js'

const MAX_PAYLOAD_DEFAULT_BYTES = 1024 ** 2
/** Less wouldn't hold a call's own metadata. */
const MAX_PAYLOAD_MIN_BYTES = 1024

/** Past the first retry, `CHANNEL_RECONNECT_INITIAL_DELAY_MS`, and a handshake. */
const CHANNEL_RECONNECT_TIMEOUT_MIN_MS = 1_000

/** A memory size such as `'512m'` or `'1.5g'`: an amount, then its unit in either case. */
const MEMORY_SIZE = /^(\d+(?:\.\d+)?)([kmg])$/i
const UNIT_MULTIPLIER = { k: 1024, m: 1024 ** 2, g: 1024 ** 3 }

type StreamConfigUser = {
  /**
   * Default transport for streamed telefunction results.
   *
   * - `'binary-inline'` (default): raw binary HTTP response body
   * - `'sse-inline'`: inline SSE response body
   * - `'channel'`: stream over the configured channel transport
   */
  transport?: StreamTransport
}

type BroadcastConfigUser = {
  /** Transport for cross-node `Broadcast` delivery. */
  transport?: BroadcastTransport
  /**
   * Called when a server subscribed to a key missed messages for good, though `publish()`
   * resolved.
   *
   * @default ({ key, reason }) =>
   *   console.error(`Broadcast delivery of '${key}' lost: ${reason}`)
   */
  onDeliveryLost?: (lost: { key: string; reason: string }) => void
  /**
   * How long, in milliseconds, a server that lost its connection to Redis, or to a key's
   * Durable Object on Cloudflare, can be away and still receive every message it missed, as
   * far as `maxMemory` and `maxKeyMemory` allow. With Redis, it also sends every message it
   * published meanwhile. Also for rooms.
   *
   * https://telefunc.com/broadcast-config
   *
   * @default 60_000
   */
  reconnectTimeout?: number
  /**
   * About how much memory this server's messages can use in Redis while they are kept for
   * servers that are away, and on this server while they wait for Redis. On Cloudflare, how
   * much a key's can use in its Durable Object, up to 32 MB. Also for rooms.
   *
   * https://telefunc.com/broadcast-config
   *
   * @default '64m'
   */
  maxMemory?: number | string
  /**
   * About how much memory a broadcast key's text messages can use, and its binary
   * messages, each within `maxMemory`. In a room: its messages, each track of each
   * participant, and the private messages to each participant. A server that was away
   * receives what it missed while that fits in half of it.
   *
   * https://telefunc.com/broadcast-config
   *
   * @default '4m'
   */
  maxKeyMemory?: number | string
}

type BroadcastConfigResolved = {
  reconnectTimeout: number
  maxMemory: number
  maxKeyMemory: number
}

type ChannelConfigUser = {
  /**
   * Transports enabled for Telefunc channels.
   * @default ['sse', 'ws']
   */
  transports?: ChannelTransports
  /**
   * Additional origins allowed to open WebSockets. A leading `*.` matches one subdomain level.
   * https://telefunc.com/transport#websocket
   * @default []
   */
  allowedOrigins?: readonly string[]
  /**
   * How long, in milliseconds, the server keeps channel state after a client
   * disconnects while waiting for a reconnect.
   */
  reconnectTimeout?: number
  /** Milliseconds to keep the shared connection alive after its last channel closes. */
  idleTimeout?: number
  /** How often, in milliseconds, the client sends a ping for channel health checks. */
  pingInterval?: number
  /**
   * The maximum memory all channels on this server can use for buffered data.
   *
   * https://telefunc.com/channel-config
   *
   * @default 25% of available process memory (1 GiB fallback, 64 MiB on Cloudflare)
   */
  maxMemory?: number | string
  /**
   * Per-channel budget for sending and buffering data, within `maxMemory`. In-flight messages can exceed it until confirmed.
   *
   * https://telefunc.com/channel-config
   *
   * @default '320m'
   */
  maxChannelMemory?: number | string
  /**
   * How long, in milliseconds, a newly created channel waits for the client to connect before closing automatically.
   */
  connectTtl?: number
  /** Minimum interval between regular upstream SSE batch POSTs, in milliseconds. */
  sseFlushThrottle?: number
  /** Delay in milliseconds before sending the first upstream SSE batch after an idle period. */
  ssePostIdleFlushDelay?: number
}

type ChannelConfigResolved = {
  transports: ChannelTransports
  reconnectTimeout: number
  idleTimeout: number
  pingInterval: number
  maxMemory: number
  maxChannelMemory: number
  connectTtl: number
  sseFlushThrottle: number
  ssePostIdleFlushDelay: number
}

/** Telefunc Server Configuration */
type ConfigUser = {
  /** See https://telefunc.com/event-based#naming-convention */
  disableNamingConvention?: boolean
  /** @deprecated `config.telefuncFiles` is deprecated, use `new Telefunc({ telefunctions })` or `serve({ telefunctions })` instead, see https://telefunc.com/install#without-transformer */
  telefuncFiles?: string[]
  /** Your project root directory, e.g. `/home/alice/code/my-app/` */
  root?: string
  /** Whether to disable ETag cache headers */
  disableEtag?: boolean
  /**
   * Whether to generate shield.
   *
   * https://telefunc.com/shield-config
   * https://telefunc.com/shield
   *
   * @default { dev: false, prod: true }
   */
  shield?:
    | {
        dev?: boolean
        prod?: boolean
      }
    | boolean
  log?: {
    /** Whether to log shield errors */
    shieldErrors?:
      | boolean
      | {
          /** Whether to log shield errors in production */
          prod?: boolean
          /** Whether to log shield errors in development */
          dev?: boolean
        }
  }
  /**
   * The most a page may send at once: the arguments of a call, or one message on a channel. Files and streams don't
   * count.
   *
   * https://telefunc.com/maxPayloadSize
   *
   * @default '1m'
   */
  maxPayloadSize?: number | string
  /** Default transport for streamed telefunction results when the client doesn't specify one. */
  stream: StreamConfigUser
  /** Enabled transports and runtime settings for Telefunc channels. */
  channel: ChannelConfigUser
  /** `Broadcast` configuration. */
  broadcast: BroadcastConfigUser
  /** Registered server extensions. Use `config.extensions.push(ext)` to add. */
  extensions: TelefuncServerExtension[]
}

type ConfigResolved = {
  root: string | null
  disableEtag: boolean
  telefuncFiles: string[] | null
  disableNamingConvention: boolean
  shield: { dev: boolean; prod: boolean }
  log: {
    shieldErrors: { dev: boolean; prod: boolean }
  }
  maxPayloadSize: number
  stream: {
    transport: StreamTransport
  }
  channel: ChannelConfigResolved
  extensions: TelefuncServerExtension[]
}

type ServerConfigState = {
  config: ConfigUser
  manifestConfig: Record<string, unknown>
  adapterMaxFrameBytes: number
  fixedMaxFrameBytes: number | undefined
  adapterMaxMemory: number | undefined
  defaultMaxMemory: number | undefined
  channelConfigInUse: boolean
  rootFromVite: string | null
  broadcastTransportChange?: (transport: BroadcastTransport) => void
  webSocketEnabled: boolean
  allowedOrigins: readonly AllowedOrigin[]
}

const globalObject = getGlobalObject<ServerConfigState>('node/server/serverConfig.ts', {
  config: { stream: {}, channel: {}, broadcast: {}, extensions: [] } as ConfigUser,
  /** Production manifest settings supply defaults for the app's server config. */
  manifestConfig: {} as Record<string, unknown>,
  /** The largest frame the adapter's runtime takes. */
  adapterMaxFrameBytes: WIRE_MAX_RAW_FRAME_BYTES,
  /** The limit of a server that is already running and can't change it (`fixMaxFrameBytes`). */
  fixedMaxFrameBytes: undefined,
  /** The default of `maxMemory` where the adapter's runtime can't tell what the process may use. */
  adapterMaxMemory: undefined,
  /** The default of `maxMemory` elsewhere: a request reads the config, and this process's memory doesn't change. */
  defaultMaxMemory: undefined,
  /** The first channel has read the config and depends on its resolved values. */
  channelConfigInUse: false,
  rootFromVite: null,
  webSocketEnabled: false,
  /** The entries of `config.channel.allowedOrigins`, parsed when it was assigned. */
  allowedOrigins: [],
})
const configState = globalObject.config

const configUser: ConfigUser = new Proxy({} as ConfigUser, {
  get(_target, prop) {
    if (prop === 'extensions') {
      return new Proxy(configState.extensions, {
        get(target, subProp, receiver) {
          if (subProp === 'push') {
            return (...exts: TelefuncServerExtension[]) => {
              for (const ext of exts) {
                const idx = target.findIndex((e) => e.name === ext.name)
                if (idx >= 0) {
                  target[idx] = ext
                } else {
                  target.push(ext)
                }
                if (ext.shieldTypes) {
                  for (const [name, verify] of Object.entries(ext.shieldTypes)) {
                    registerShieldType(name, verify)
                  }
                }
              }
              return target.length
            }
          }
          return Reflect.get(target, subProp, receiver)
        },
      })
    }
    if (prop === 'stream') {
      return new Proxy({} as StreamConfigUser, {
        get(_t, subProp) {
          return configState.stream[subProp as keyof StreamConfigUser]
        },
        set(_t, subProp, val) {
          if (typeof subProp !== 'string') return true
          configState.stream = parseStreamConfig({ ...configState.stream, [subProp]: val })
          return true
        },
      })
    }
    if (prop === 'channel') {
      return new Proxy({} as ChannelConfigUser, {
        get(_t, subProp) {
          return configState.channel[subProp as keyof ChannelConfigUser]
        },
        set(_t, subProp, val) {
          if (typeof subProp !== 'string') return true
          applyChannelConfig({ ...configState.channel, [subProp]: val })
          return true
        },
      })
    }
    if (prop === 'broadcast') {
      return new Proxy({} as ConfigUser['broadcast'], {
        get(_t, subProp) {
          return configState.broadcast[subProp as keyof ConfigUser['broadcast']]
        },
        set(_t, subProp, val) {
          if (typeof subProp !== 'string') return true
          applyBroadcastConfig({ ...configState.broadcast, [subProp]: val })
          return true
        },
      })
    }
    return configState[prop as keyof typeof configState]
  },
  set(_target, prop, val) {
    applyUserConfig(prop, val)
    fillFromManifest()
    return true
  },
})

function getServerConfig(): ConfigResolved {
  return {
    disableEtag: configState.disableEtag ?? false,
    disableNamingConvention: configState.disableNamingConvention ?? false,
    shield:
      typeof configState.shield === 'boolean'
        ? { dev: configState.shield, prod: configState.shield }
        : { dev: configState.shield?.dev ?? false, prod: configState.shield?.prod ?? true },
    log: {
      shieldErrors: (() => {
        const shieldErrors = configState.log?.shieldErrors ?? {}
        if (typeof shieldErrors === 'boolean') return { dev: shieldErrors, prod: shieldErrors }
        return {
          dev: shieldErrors.dev ?? true,
          prod: shieldErrors.prod ?? true,
        }
      })(),
    },
    telefuncFiles: (() => {
      if (configState.telefuncFiles) {
        return configState.telefuncFiles.map(toPosixPath)
      }
      return null
    })(),
    root: (() => {
      if (configState.root) {
        return toPosixPath(configState.root)
      }
      // Cloudflare Workers does not expose a project directory.
      const { rootFromVite } = globalObject
      if (rootFromVite) {
        assertPosixPath(rootFromVite)
        return rootFromVite
      }
      if (typeof process == 'undefined' || !hasProp(process, 'cwd')) return null
      return toPosixPath(process.cwd())
    })(),
    maxPayloadSize: getMaxPayloadSize(),
    stream: {
      transport: configState.stream.transport || DEFAULT_STREAM_TRANSPORT,
    },
    channel: resolveChannelConfig(configState.channel),
    extensions: configState.extensions,
  }
}

function resolveChannelConfig(channel: ChannelConfigUser): ChannelConfigResolved {
  const reconnectTimeout = channel.reconnectTimeout ?? CHANNEL_RECONNECT_TIMEOUT_MS
  return {
    transports: channel.transports ?? [...DEFAULT_SERVER_CHANNEL_TRANSPORTS],
    reconnectTimeout,
    // Reuse an idle wire for at most the reconnect window.
    idleTimeout: channel.idleTimeout ?? Math.min(reconnectTimeout, CHANNEL_IDLE_TIMEOUT_MS),
    pingInterval: channel.pingInterval ?? CHANNEL_PING_INTERVAL_MS,
    connectTtl: channel.connectTtl ?? CHANNEL_CONNECT_TTL_MS,
    maxMemory:
      parseMemorySize(channel.maxMemory) ??
      globalObject.adapterMaxMemory ??
      (globalObject.defaultMaxMemory ??= defaultMaxMemory()),
    maxChannelMemory: parseMemorySize(channel.maxChannelMemory) ?? CHANNEL_HOLD_MAX_BYTES,
    sseFlushThrottle: channel.sseFlushThrottle ?? SSE_FLUSH_THROTTLE_MS,
    ssePostIdleFlushDelay: channel.ssePostIdleFlushDelay ?? SSE_POST_IDLE_FLUSH_DELAY_MS,
  }
}

/** What a process may use where the runtime can't tell. */
const DEFAULT_PROCESS_MEMORY_BYTES = 4 * 1024 * 1024 * 1024

/** A quarter of what the process may use: channels hold bytes outside the JS heap, which the rest of the process needs too. */
function defaultMaxMemory(): number {
  const process = globalThis.process
  try {
    const total = process?.getBuiltinModule?.('node:os')?.totalmem() ?? DEFAULT_PROCESS_MEMORY_BYTES
    return Math.floor(Math.min(process?.constrainedMemory?.() || total, total) / 4)
  } catch {
    // Deno may deny access to system memory information.
    return DEFAULT_PROCESS_MEMORY_BYTES / 4
  }
}

/** The settings a channel runs by, which can't change from here on. */
function getChannelConfig(): ChannelConfigResolved {
  globalObject.channelConfigInUse = true
  return resolveChannelConfig(configState.channel)
}

/** What a backend keeps for a server that is away. */
function getBroadcastConfig(): BroadcastConfigResolved {
  const { reconnectTimeout, maxMemory, maxKeyMemory } = configState.broadcast
  return {
    reconnectTimeout: reconnectTimeout ?? BROADCAST_RECONNECT_TIMEOUT_MS,
    maxMemory: parseMemorySize(maxMemory) ?? BROADCAST_KEPT_MAX_BYTES,
    maxKeyMemory: parseMemorySize(maxKeyMemory) ?? BROADCAST_KEY_KEPT_MAX_BYTES,
  }
}

function enableWebSocket(): void {
  globalObject.webSocketEnabled = true
}

function isWebSocketEnabled(): boolean {
  return globalObject.webSocketEnabled
}

/** Reads the parsed origin rules without locking channel settings on a refused WebSocket upgrade. */
function getAllowedOrigins(): readonly AllowedOrigin[] {
  return globalObject.allowedOrigins
}

/** The user's settings as plain data, for the production manifest. (`extensions` and `broadcast` are runtime objects; `root` and `telefuncFiles` are paths on the build machine.) */
function getManifestConfig(): Record<string, unknown> {
  const { extensions, broadcast, root, telefuncFiles, ...manifestConfig } = configState
  return manifestConfig
}

/** The app's server code wins: the manifest fills only the settings it leaves unset, whichever of the two runs first. */
function applyManifestConfig(manifestConfig: Record<string, unknown>): void {
  globalObject.manifestConfig = manifestConfig
  fillFromManifest()
}

function fillFromManifest(): void {
  for (const [prop, val] of Object.entries(globalObject.manifestConfig)) {
    applyUserConfig(prop, fillUnset(configState[prop as keyof ConfigUser], val))
  }
}

function fillUnset(current: unknown, val: unknown): unknown {
  if (current === undefined) return val
  if (!isPlainObject(val) || !isPlainObject(current)) return current
  const filled = { ...current }
  for (const [key, valNested] of Object.entries(val)) filled[key] = fillUnset(current[key], valNested)
  return filled
}

/** How long a gone client is still held: until its drop is noticed at the ping deadline, then for `reconnectTimeout`.
 *  The longest, a page's over SSE: the client's transport isn't known where this is read. */
function reconnectWindow(): number {
  const c = getChannelConfig()
  return reconnectWindowOf(c.pingInterval, c.reconnectTimeout, CHANNEL_TRANSPORT.SSE)
}

/** Extension wire types are consumed after user modules may have registered more extensions.
 * Keep them out of the request-start config snapshot and resolve only at the operation that uses them. */
function getServerExtensionTypes() {
  return {
    responseTypes: configState.extensions.flatMap((ext) => ext.responseTypes ?? []),
    requestTypes: configState.extensions.flatMap((ext) => ext.requestTypes ?? []),
  }
}

/** @internal The runtime's limits. It ends a WebSocket on a message past `maxFrameBytes`: the page refuses one, told by each
 *  channel the server makes and by each RECONCILED. */
function setAdapterLimits({ maxFrameBytes, maxMemory }: { maxFrameBytes: number; maxMemory: number }): void {
  globalObject.adapterMaxFrameBytes = maxFrameBytes
  globalObject.adapterMaxMemory = maxMemory
}

function getMaxPayloadSize(): number {
  return parseMemorySize(configState.maxPayloadSize) ?? MAX_PAYLOAD_DEFAULT_BYTES
}

/** The largest frame that carries a page's message: `config.maxPayloadSize`, or the runtime's limit where it is less. */
function getMaxMessageFrameBytes(): number {
  return Math.min(getMaxPayloadSize(), globalObject.adapterMaxFrameBytes)
}

/** The largest frame of any kind a page sends, and so its largest WebSocket message, as small frames share one of 16 KiB:
 *  a control frame names every channel the page holds, however small `config.maxPayloadSize`. */
function getMaxFrameBytes(): number {
  return Math.max(getMaxMessageFrameBytes(), WIRE_MAX_CTRL_FRAME_BYTES)
}

/** `getMaxFrameBytes()` for a server that reads it once, as it starts: `config.maxPayloadSize` can't pass it from then
 *  on. */
function fixMaxFrameBytes(): number {
  globalObject.fixedMaxFrameBytes = getMaxFrameBytes()
  return globalObject.fixedMaxFrameBytes
}

function applyUserConfig(prop: string | symbol, val: unknown) {
  if (typeof prop !== 'string') return

  if (prop === 'root') {
    assertUsage(typeof val === 'string', 'config.root should be a string')
    assertUsage(pathIsAbsolute(val), 'config.root should be an absolute path')
    configState.root = val
  } else if (prop === 'telefuncUrl') {
    assertUsage(
      false,
      "config.telefuncUrl is a client setting: set it on the client only (`import { config } from 'telefunc/client'`), as the server answers Telefunc's requests at any URL, see https://telefunc.com/telefuncUrl",
    )
  } else if (prop === 'telefuncFiles') {
    // TO-DO/next-major-release: remove
    assertWarning(
      false,
      '`config.telefuncFiles` is deprecated, use `new Telefunc({ telefunctions })` or `serve({ telefunctions })` instead, see https://telefunc.com/install#without-transformer',
      { onlyOnce: true },
    )
    const wrongType = 'config.telefuncFiles should be a list of paths'
    assertUsage(Array.isArray(val), wrongType)
    for (const item of val) {
      assertUsage(typeof item === 'string', wrongType)
      assertUsage(pathIsAbsolute(item), `[config.telefuncFiles] ${item} should be an absolute path`)
      assertUsage(
        isTelefuncFilePath(toPosixPath(item)),
        `[config.telefuncFiles] ${item} doesn't contain \`.telefunc.\``,
      )
    }
    configState.telefuncFiles = val
  } else if (prop === 'disableEtag') {
    assertUsage(typeof val === 'boolean', 'config.disableEtag should be a boolean')
    configState.disableEtag = val
  } else if (prop === 'disableNamingConvention') {
    assertUsage(typeof val === 'boolean', 'config.disableNamingConvention should be a boolean')
    configState.disableNamingConvention = val
  } else if (prop === 'shield') {
    assertUsage(typeof val === 'boolean' || isObject(val), 'config.shield should be a boolean or object')
    if (hasProp(val, 'dev')) assertUsage(hasProp(val, 'dev', 'boolean'), 'config.shield.dev should be a boolean')
    if (hasProp(val, 'prod')) assertUsage(hasProp(val, 'prod', 'boolean'), 'config.shield.prod should be a boolean')
    configState.shield = val as ConfigUser['shield']
  } else if (prop === 'log') {
    assertUsage(isObject(val), 'config.log should be an object')
    if (hasProp(val, 'shieldErrors')) {
      const { shieldErrors } = val
      assertUsage(
        typeof shieldErrors === 'boolean' || isObject(shieldErrors),
        'config.log.shieldErrors should be either a boolean or an object with dev and prod boolean properties',
      )
      if (hasProp(shieldErrors, 'dev')) {
        assertUsage(hasProp(shieldErrors, 'dev', 'boolean'), 'config.log.shieldErrors.dev should be a boolean')
      }
      if (hasProp(shieldErrors, 'prod')) {
        assertUsage(hasProp(shieldErrors, 'prod', 'boolean'), 'config.log.shieldErrors.prod should be a boolean')
      }
    }
    configState.log = val as ConfigUser['log']
  } else if (prop === 'maxPayloadSize') {
    const bytes = parseMemorySize(val)
    assertUsage(
      bytes !== null && bytes >= MAX_PAYLOAD_MIN_BYTES,
      `Set config.maxPayloadSize to a number of bytes or a size such as '4m', of at least ${MAX_PAYLOAD_MIN_BYTES} bytes ('1k'), see https://telefunc.com/maxPayloadSize`,
    )
    assertUsage(
      bytes <= (globalObject.fixedMaxFrameBytes ?? Number.POSITIVE_INFINITY),
      'Set config.maxPayloadSize before you use `telefunc.websocket`: Bun keeps the limit it gets there, see https://telefunc.com/maxPayloadSize',
    )
    configState.maxPayloadSize = bytes
  } else if (prop === 'stream') {
    configState.stream = parseStreamConfig(val)
  } else if (prop === 'channel') {
    applyChannelConfig(val)
  } else if (prop === 'broadcast') {
    applyBroadcastConfig(val)
  } else if (prop === 'extensions') {
    assertUsage(Array.isArray(val), 'config.extensions should be an array')
    configState.extensions = val as TelefuncServerExtension[]
  } else {
    assertUsage(false, `Unknown config.${prop}`)
  }
}

function applyChannelConfig(val: unknown): void {
  assertUsage(isObject(val), 'config.channel should be an object')
  const next: ChannelConfigUser = {}
  const allowedOrigins: AllowedOrigin[] = []
  for (const [key, value] of Object.entries(val)) {
    const configPath = `config.channel.${key}`
    switch (key) {
      case 'transports':
        next.transports = validateChannelTransports(value, configPath, "['sse'] or ['ws']")
        break
      case 'allowedOrigins': {
        assertUsage(Array.isArray(value), `\`${configPath}\` should be an array of origins`)
        // `for…of` reads a hole as `undefined`, which is no origin.
        for (const entry of value) {
          const allowed = typeof entry === 'string' ? parseAllowedOrigin(entry) : NOT_AN_ORIGIN
          assertUsage(typeof allowed !== 'string', `\`${configPath}\` lists ${JSON.stringify(entry)}: ${allowed}`)
          allowedOrigins.push(allowed)
        }
        // Its own copy: a later change of the caller's array changes nothing, and reading it back can't change it.
        next[key] = Object.freeze(value.slice())
        break
      }
      case 'pingInterval':
        assertDuration(
          value,
          configPath,
          PING_INTERVAL_MAX_MS,
          'as its deadline, up to two and a half times it, is at most the longest a timer waits',
        )
        assertUsage(
          value >= CHANNEL_PING_INTERVAL_MIN_MS,
          `\`${configPath}\` should be at least ${CHANNEL_PING_INTERVAL_MIN_MS}: more pings than that flood the wire`,
        )
        next[key] = value
        break
      case 'connectTtl':
      case 'idleTimeout':
      case 'sseFlushThrottle':
      case 'ssePostIdleFlushDelay':
        assertDuration(value, configPath, TIMER_DELAY_MAX_MS, 'the longest a timer waits')
        next[key] = value
        break
      case 'reconnectTimeout':
        assertDuration(value, configPath, TIMER_DELAY_MAX_MS, 'the longest a timer waits')
        assertUsage(
          value >= CHANNEL_RECONNECT_TIMEOUT_MIN_MS,
          `\`${configPath}\` should be at least ${CHANNEL_RECONNECT_TIMEOUT_MIN_MS}: a client that lost its connection retries within ${CHANNEL_RECONNECT_INITIAL_DELAY_MS} ms, so in less its channels may close before it is back`,
        )
        next[key] = value
        break
      case 'maxMemory':
      case 'maxChannelMemory': {
        const bytes = parseMemorySize(value)
        assertUsage(
          bytes !== null && bytes >= CREDIT_WINDOW_INITIAL_BYTES,
          `\`${configPath}\` should be a number of bytes, or a size such as '4g' or '512m', of at least ${CREDIT_WINDOW_INITIAL_BYTES}: a channel's credit window starts at that`,
        )
        next[key] = bytes
        break
      }
      default:
        assertUsage(false, `Unknown ${configPath}`)
    }
  }
  assertUsage(
    !globalObject.channelConfigInUse ||
      (JSON.stringify(resolveChannelConfig(next)) === JSON.stringify(resolveChannelConfig(configState.channel)) &&
        JSON.stringify(allowedOrigins) === JSON.stringify(globalObject.allowedOrigins)),
    "`config.channel` can't change once the server has used it, from its first channel or page connection on, as those already open would keep the old values: set it before the server handles a request",
  )
  configState.channel = next
  globalObject.allowedOrigins = allowedOrigins
}

/** Parses whole bytes or a size such as `'4g'`. */
function parseMemorySize(value: unknown): number | null {
  if (typeof value === 'number') return Number.isSafeInteger(value) ? value : null
  if (typeof value !== 'string') return null
  const match = MEMORY_SIZE.exec(value)
  if (match === null) return null
  const [, amount, unit] = match
  assert(amount !== undefined && unit !== undefined)
  const multiplier = UNIT_MULTIPLIER[unit.toLowerCase() as keyof typeof UNIT_MULTIPLIER]
  return Math.floor(Number(amount) * multiplier)
}

function applyBroadcastConfig(val: unknown): void {
  assertUsage(isObject(val), 'config.broadcast should be an object')
  const next: BroadcastConfigUser = {}
  // A transport in effect stays without `transport`: the running Broadcast
  // can't return to the installed backend.
  if (configState.broadcast.transport) next.transport = configState.broadcast.transport
  for (const [key, value] of Object.entries(val)) {
    if (key === 'transport') {
      assertUsage(
        hasProp(value, 'send', 'function') &&
          hasProp(value, 'listen', 'function') &&
          hasProp(value, 'sendBinary', 'function') &&
          hasProp(value, 'listenBinary', 'function'),
        'config.broadcast.transport must be a BroadcastTransport with send(), listen(), sendBinary() and ' +
          'listenBinary() methods',
      )
      // A runtime check proves each method is a function, never its signature.
      next.transport = value as BroadcastTransport
    } else if (key === 'onDeliveryLost') {
      assertUsage(typeof value === 'function', 'config.broadcast.onDeliveryLost should be a function')
      // `typeof` narrows to `Function`, never to the listener's signature.
      next.onDeliveryLost = value as BroadcastConfigUser['onDeliveryLost']
    } else if (key === 'reconnectTimeout') {
      assertDuration(value, 'config.broadcast.reconnectTimeout', TIMER_DELAY_MAX_MS, 'the longest a timer waits')
      next.reconnectTimeout = value
    } else if (key === 'maxMemory' || key === 'maxKeyMemory') {
      const bytes = parseMemorySize(value)
      assertUsage(
        bytes !== null && bytes >= 0,
        `\`config.broadcast.${key}\` should be a number of bytes, or a size such as '4g' or '512m'`,
      )
      next[key] = bytes
    } else {
      assertUsage(false, `Unknown config.broadcast.${key}`)
    }
  }
  configState.broadcast = next
  if (next.transport) globalObject.broadcastTransportChange?.(next.transport)
}

function onBroadcastTransportChange(listener: (transport: BroadcastTransport) => void): void {
  globalObject.broadcastTransportChange = listener
  if (configState.broadcast.transport) listener(configState.broadcast.transport)
}

function setRootFromVite(root: string) {
  globalObject.rootFromVite = root
}
