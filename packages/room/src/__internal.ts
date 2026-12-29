// For packages built on Room, never for apps: what a package adds to every participant,
// its private messages, who receives a group of a participant's tracks, and a room as the
// page has it.
export { defineParticipantField, sendPrivate, watchersOf } from './shared/participantFields.js'
export { followRoom, roomOfHeld } from './client/page.js'
export type { ParticipantField, ParticipantFieldView } from './shared/participantFields.js'
