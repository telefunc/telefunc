import telefunc from 'telefunc/vite'
import react from '@vitejs/plugin-react'
import vike from 'vike/plugin'
import type { Plugin, UserConfig } from 'vite'

/** Writes the modules of each client chunk to `chunk-modules.json`, which `.testRun.ts` reads. */
const chunkModules: Plugin = {
  name: 'test:chunk-modules',
  apply: 'build',
  applyToEnvironment: (environment) => environment.name === 'client',
  generateBundle(_, bundle) {
    const modules: Record<string, string[]> = {}
    for (const chunk of Object.values(bundle)) {
      if (chunk.type === 'chunk') modules[`/${chunk.fileName}`] = chunk.moduleIds
    }
    this.emitFile({ type: 'asset', fileName: 'chunk-modules.json', source: JSON.stringify(modules) })
  },
}

export default {
  plugins: [react(), vike(), telefunc(), chunkModules],
  build: {
    outDir: `${__dirname}/../../test/playground/dist/nested`,
  },
} satisfies UserConfig
