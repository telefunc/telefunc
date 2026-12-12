export { responseTypes }
export { ClientBroadcast } from '../../channel/client/ClientBroadcast.js'

import type { FeatureResponseTypes } from './response/registry.js'
import { broadcastReviver } from './response/broadcast.js'
import { SERIALIZER_PREFIX_BROADCAST } from '../../constants.js'

const responseTypes: FeatureResponseTypes<'broadcasts'> = { [SERIALIZER_PREFIX_BROADCAST]: broadcastReviver }
