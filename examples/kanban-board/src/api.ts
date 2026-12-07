export { api }

// Revive the rooms and live values the telefunctions return: no `.telefunc.ts` file imports them for this app.
import '@telefunc/room/client'
import '@telefunc/live/wire'
import { createClient } from 'telefunc/client'
import type { Telefunctions } from './telefunctions'

const api = createClient<Telefunctions>()
