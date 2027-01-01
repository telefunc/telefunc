export { LIVE_PREFIX, EXTENSION_NAME }
export type { LiveMetadata }

// Shared by both halves of the wire, and free of runtime imports: neither side may pull in the other's.

const LIVE_PREFIX = '!TelefuncLive:'
const EXTENSION_NAME = '@telefunc/live'

type LiveMetadata = { data: unknown; channelId: string }
