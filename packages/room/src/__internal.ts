// For packages built on Room, never for apps: what a package adds to every participant and
// to `me`, its private messages, who receives a group of a participant's tracks, and a room
// as the page has it.
export {
  defineParticipantField,
  defineOwnMethod,
  sendPrivate,
  watchersOf,
  onPresence,
} from './shared/participantFields.js'
export { followRoom, roomOfHeld } from './client/page.js'
export type { ParticipantField, ParticipantFieldView } from './shared/participantFields.js'
