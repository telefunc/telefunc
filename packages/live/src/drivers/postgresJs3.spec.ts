// The cases of postgres.js on postgres.js 3.

import { vi } from 'vitest'

vi.mock('postgres', () => import('postgres3'))
await import('./postgresJs.spec.js')
