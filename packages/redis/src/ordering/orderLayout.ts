export { WORD, COUNT_BYTES, ID_BYTES, COMMIT_BYTES, ID_AT, PREV_AT, SIZE_AT, HEADER_BYTES, LANE, BROADCAST }

// A sender and its count, and a commit's place and time.
const WORD = 8
const COUNT_BYTES = 6
const ID_BYTES = WORD + COUNT_BYTES
const COMMIT_BYTES = 2 * WORD

// An ordering frame starts with the sequence and time, two ids and the header's length in bytes.
const ID_AT = 2 * WORD
const PREV_AT = ID_AT + ID_BYTES
const SIZE_AT = PREV_AT + ID_BYTES
const HEADER_BYTES = SIZE_AT + 1

// Each order record ends with the start time and byte count of each kind's list.
const LANE = { format: '<dc14c16dd', bytes: WORD + ID_BYTES + COMMIT_BYTES + 2 * WORD }
const BROADCAST = {
  format: '<dddc14c14c16c16dddd',
  bytes: WORD + 2 * LANE.bytes,
  textId: 3 * WORD,
  binaryId: 3 * WORD + ID_BYTES,
  textCommit: 3 * WORD + 2 * ID_BYTES,
  binaryCommit: 3 * WORD + 2 * ID_BYTES + COMMIT_BYTES,
}
