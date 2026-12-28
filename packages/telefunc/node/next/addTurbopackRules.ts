export { addTurbopackRules }

import { createRequire } from 'node:module'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import type { NextConfig } from 'next'
import { assert, assertUsage } from '../../utils/assert.js'
import { isVersionMatch } from '../../utils/assertVersion.js'
import { projectInfo } from '../../utils/projectInfo.js'
import { getServerConfig } from '../server/serverConfig.js'
import { SCRIPT_FILE_RE, TELEFUNC_FILE_RE } from '../shared/fileSelectors.js'

type Turbopack = NextConfig['turbopack']

const directory = path.dirname(fileURLToPath(import.meta.url))
const loader = path.join(directory, 'turbopackLoader.js')
const filesLoader = path.join(directory, 'turbopackFilesLoader.js')
// Turbopack matches a file's path from the app's folder, never its absolute path
const filesModule = '**/telefunc/dist/node/server/runTelefunc/loadTelefuncFilesUsingBundler.js'
const TELEFUNC_RE = /telefunc/

function addTurbopackRules(turbopack: Turbopack): Turbopack {
  // Next.js sets it when it runs Turbopack, and not when it runs webpack
  if (!process.env.TURBOPACK) return turbopack
  assertNextVersion()
  const appModules = [
    { not: 'foreign' as const },
    { path: SCRIPT_FILE_RE },
    { any: [{ path: TELEFUNC_FILE_RE }, { content: TELEFUNC_RE }] },
  ]
  // Turbopack keeps a loader's output on disk until its options change
  const version = projectInfo.projectVersion
  const options = { version, shield: getServerConfig().shield }
  const rules = turbopack?.rules ?? {}
  return {
    ...turbopack,
    rules: {
      ...rules,
      '*': [
        {
          condition: { all: ['browser' as const, ...appModules] },
          loaders: [{ loader, options: { isServerSide: false, ...options } }],
        },
        {
          condition: { all: [{ not: 'browser' as const }, ...appModules] },
          loaders: [{ loader, options: { isServerSide: true, ...options } }],
        },
        {
          condition: { path: filesModule },
          loaders: [{ loader: filesLoader, options: { version } }],
        },
        ...[rules['*'] ?? []].flat(),
      ],
    },
  }
}

/** `import.meta.glob()` gives each file's path from the app's root since Next.js 16.4. */
function assertNextVersion(): void {
  const script = process.argv[1]
  assert(script)
  // From the running script: `next dev <directory>` can run another Next.js than the current directory's
  const { version } = createRequire(script)('next/package.json')
  assertUsage(
    isVersionMatch(version, ['16.4.0']),
    [
      `Telefunc needs Next.js 16.4 or above to work with Turbopack, but you're using Next.js ${version}.`,
      'Update Next.js or use webpack instead, see https://telefunc.com/next',
    ].join(' '),
  )
}
