export { heldDeliveries }

/** By key, what a session's deliveries of it wait on, which `onHold()` sets and
 *  `onRelease()` settles in that session's Durable Object: workerd fails a wait on a
 *  promise that the Worker's request made. */
const heldDeliveries = new Map<string, PromiseWithResolvers<void>>()
