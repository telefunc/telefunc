export { roomMigrations, directoryMigrations }

import { roomSchema } from './001-room.js'
import { directorySchema } from './001-directory.js'

const roomMigrations = [roomSchema]
const directoryMigrations = [directorySchema]
