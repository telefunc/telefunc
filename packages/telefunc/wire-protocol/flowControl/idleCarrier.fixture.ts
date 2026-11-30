export { idleCarrier }

import { LossyCarrier } from './LossyCarrier.js'

/** A carrier no receipt reaches, on a path that takes every value. */
function idleCarrier(): LossyCarrier {
  return new LossyCarrier({
    transmittedBytes: 0,
    reservedBytes: 0,
    confirmedBytes: 0,
    ackGapMs: () => 0,
    ask() {},
    asksAhead: false,
    fitsNext: () => true,
    roomWanted() {},
    idlesBetweenBatches: () => false,
  })
}
