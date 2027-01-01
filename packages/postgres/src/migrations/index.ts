export { migrations }

import { initial } from './001-initial.js'

// A migration's position is its number. Append new migrations and leave released ones unchanged.
const migrations = [initial]
