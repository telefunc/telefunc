import { configDefaults, defineConfig } from 'vitest/config'

export default defineConfig({
  test: {
    // **/*.test.ts => @brillout/test-e2e
    include: ['packages/**/*.spec.ts'],
    // Store specs run against databases in Docker.
    exclude: [...configDefaults.exclude, 'packages/*/src/**/*.store.spec.ts'],
    // GcRegistry.spec.ts uses real garbage collection.
    poolOptions: { forks: { execArgv: ['--expose-gc'] } },
  },
})
