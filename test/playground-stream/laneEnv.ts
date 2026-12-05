export { parseChannelTransports, parseStreamMode, PING_INTERVAL_MS }
export type { ChannelTransport, StreamMode }

// Imported by the page, the server and the test process alike: no Playwright and no `node:*` here.

type ChannelTransport = 'sse' | 'ws'
type StreamMode = 'binary-inline' | 'sse-inline' | 'channel'

/** The server's `config.channel.pingInterval`, unless the lane's `channelConfig` sets another. */
const PING_INTERVAL_MS = 1000

/** `config.channel.transports` as PUBLIC_ENV__CHANNEL_TRANSPORTS sets it, for the page and for the runners alike:
 *  `['sse']` when it is unset or empty. */
function parseChannelTransports(value: string | undefined): ChannelTransport[] {
  const parsed: unknown = JSON.parse(value || '["sse"]')
  if (
    !Array.isArray(parsed) ||
    parsed.length === 0 ||
    !parsed.every((transport) => transport === 'sse' || transport === 'ws')
  ) {
    throw new Error(`Invalid PUBLIC_ENV__CHANNEL_TRANSPORTS: ${value ?? '(unset)'}`)
  }
  return parsed
}

/** `config.stream.transport` as PUBLIC_ENV__STREAM_TRANSPORT sets it: `'channel'` when it is unset or empty. */
function parseStreamMode(value: string | undefined): StreamMode {
  const mode = value || 'channel'
  if (mode !== 'binary-inline' && mode !== 'sse-inline' && mode !== 'channel') {
    throw new Error(`Invalid PUBLIC_ENV__STREAM_TRANSPORT: ${value}`)
  }
  return mode
}
