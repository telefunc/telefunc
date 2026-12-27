export { addTurbopackRules }

import { createRequire } from 'node:module'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import type { NextConfig } from 'next'
import pc from '@brillout/picocolors'
import { assert, assertUsage } from '../../utils/assert.js'
import { isVersionMatch } from '../../utils/assertVersion.js'
import { projectInfo } from '../../utils/projectInfo.js'
import { getManifestConfig } from '../server/serverConfig.js'
import { SCRIPT_FILE_RE, TELEFUNC_FILE_RE } from '../webpack/install.js'

type Turbopack = NextConfig['turbopack']

const loader = path.join(path.dirname(fileURLToPath(import.meta.url)), 'turbopackLoader.js')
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
  const options = { version: projectInfo.projectVersion, config: JSON.stringify(getManifestConfig()) }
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
      `Update Next.js, or run webpack instead: ${pc.cyan('next dev --webpack')} and ${pc.cyan('next build --webpack')}.`,
      'See https://telefunc.com/next',
    ].join(' '),
  )
}
