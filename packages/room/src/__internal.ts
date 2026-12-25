// For packages built on Room, never for apps: what a package adds to every participant and
// to `me`, its private messages, who receives a group of a participant's tracks, and the
// presence `me` sees.
export {
  defineParticipantField,
  defineOwnMethod,
  sendPrivate,
  watchersOf,
  onPresence,
} from './shared/participantFields.js'
export type { ParticipantField, ParticipantFieldView } from './shared/participantFields.js'
