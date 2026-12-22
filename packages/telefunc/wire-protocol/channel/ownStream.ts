export { EVERY_STREAM }

/** The stream of a frame that must arrive after the lossy ones of every
 *  stream of its channel: a broadcast's plain publish, as its key orders
 *  both kinds. No lossy frame is of it. */
const EVERY_STREAM = '*'
