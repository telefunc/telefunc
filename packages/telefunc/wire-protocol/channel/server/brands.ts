export { SERVER_CHANNEL_BRAND, SERVER_BROADCAST_BRAND }

const SERVER_CHANNEL_BRAND: unique symbol = Symbol.for('telefunc.ServerChannel')
const SERVER_BROADCAST_BRAND: unique symbol = Symbol.for('ServerBroadcast')
