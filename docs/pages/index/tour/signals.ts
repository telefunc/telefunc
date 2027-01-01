export { spark, burst, space }

import type { Signal } from '../arrows/picture'

/** Larger than a screen is high */
const EVERYWHERE = 1000
/** Minimum spacing of ordinary arrowheads from one side, in seconds */
const HEADWAY = 0.42

type Side = Signal['from']

/** At the height of what happened */
function spark(at: number, from: Side, bottom: number): Signal {
  return { at, from, bottom, reach: 114, isHead: false }
}

/** As high as the screens */
function burst(at: number, from: Side, bottom: number): Signal {
  return { at, from, bottom, reach: EVERYWHERE, isHead: true }
}

/** Gives an arrowhead to the first signal and to those that come long enough after the one before */
function space() {
  const heads = [-Infinity, -Infinity]
  return (signal: Signal): Signal => {
    const isHead = signal.isHead || signal.at - heads[signal.from] >= HEADWAY
    if (isHead) heads[signal.from] = signal.at
    return { ...signal, isHead }
  }
}
