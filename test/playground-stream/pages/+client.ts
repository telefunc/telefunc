import { config } from 'telefunc/client'
import { parseChannelTransports, parseStreamMode } from '../laneEnv'

config.stream.transport = parseStreamMode(import.meta.env.PUBLIC_ENV__STREAM_TRANSPORT)
config.channel.transports = parseChannelTransports(import.meta.env.PUBLIC_ENV__CHANNEL_TRANSPORTS)
