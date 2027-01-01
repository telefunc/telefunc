// For 0.5.x, append numbered files here. Never edit, remove or reorder a released migration.
// Add only tables, non-unique indexes and columns that allow NULL or have a default. Never move data.
// Older versions insert rows without the new columns. Update only the columns you know.
// Add only optional fields to stored JSON and calls. Keep each field's meaning.
// Send a new kind of call only if the sender can handle a refusal.

export { roomMigrations, directoryMigrations }

import { roomSchema } from './001-room.js'
import { directorySchema } from './001-directory.js'

const roomMigrations = [roomSchema]
const directoryMigrations = [directorySchema]
