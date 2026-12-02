import { config } from 'telefunc/client'
import { parseChannelTransports, parseStreamMode } from '../laneEnv'

// config.stream.transport = "binary-inline"
// config.channel.transports = ["sse"]

const channelTransports = parseChannelTransports(import.meta.env.PUBLIC_ENV__CHANNEL_TRANSPORTS)
config.stream.transport = parseStreamMode(import.meta.env.PUBLIC_ENV__STREAM_TRANSPORT)
config.channel.transports = channelTransports
// config.channel.transports = ['ws']
// config.channel.transports = ['sse', 'ws']
