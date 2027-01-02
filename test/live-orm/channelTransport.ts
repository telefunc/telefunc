import { config } from 'telefunc/client'

// Set before LiveOrm renders so every telefunction call uses the lane's transport (Vike loads `+client.ts` in parallel with hydration).
if (typeof window !== 'undefined')
  config.channel.transports = JSON.parse(import.meta.env.PUBLIC_ENV__CHANNEL_TRANSPORTS || '["sse"]')
