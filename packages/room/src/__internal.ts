// For packages built on Room, never for apps: what a package adds to every participant,
// its private messages, who receives a group of a participant's tracks, and which room a
// participant of the page is in.
export { defineParticipantField, sendPrivate, watchersOf } from './shared/participantFields.js'
export { roomOfHeld } from './client/page.js'
export type { ParticipantField, ParticipantFieldView } from './shared/participantFields.js'
