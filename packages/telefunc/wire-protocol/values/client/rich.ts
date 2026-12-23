// What a plain call never needs: `code.ts` loads this module on demand.
export { ClientChannel } from '../../channel/client/ClientChannel.js'
export { pumpClientProducerToChannel } from './request/pumpToChannel.js'
export { parseResponse, reviveResponse } from './response/parse.js'
