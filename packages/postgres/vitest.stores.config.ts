import { fileURLToPath } from 'node:url'
import { defineConfig } from 'vitest/config'

export default defineConfig({
  test: {
    dir: fileURLToPath(new URL('src', import.meta.url)),
    include: ['**/*.store.spec.ts'],
    globalSetup: [fileURLToPath(new URL('test/setup.ts', import.meta.url))],
    fileParallelism: false,
    testTimeout: 30_000,
  },
})
