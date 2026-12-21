import { config } from 'telefunc/client'

// A test runs the page's channels over SSE, or over a WebSocket.
config.channel.transports = JSON.parse(import.meta.env.PUBLIC_ENV__CHANNEL_TRANSPORTS || '["sse"]')
