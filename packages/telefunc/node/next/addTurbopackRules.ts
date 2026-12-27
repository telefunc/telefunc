export { addTurbopackRules }

import { createRequire } from 'node:module'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import type { NextConfig } from 'next'
import { projectInfo } from '../../utils/projectInfo.js'
import { getManifestConfig } from '../server/serverConfig.js'
import { SCRIPT_FILE_RE, TELEFUNC_FILE_RE } from '../webpack/install.js'

type Turbopack = NextConfig['turbopack']

const loader = path.join(path.dirname(fileURLToPath(import.meta.url)), 'turbopackLoader.js')
const TELEFUNC_RE = /telefunc/

function addTurbopackRules(turbopack: Turbopack): Turbopack {
  if (!hasRuleConditions()) return turbopack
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

// Next.js 15 has another form of rules, and builds with webpack by default
function hasRuleConditions(): boolean {
  const require = createRequire(path.join(process.cwd(), 'package.json'))
  let version: string
  try {
    version = require('next/package.json').version
  } catch {
    // `next dev <directory>`
    return true
  }
  return Number(version.split('.')[0]) >= 16
}
