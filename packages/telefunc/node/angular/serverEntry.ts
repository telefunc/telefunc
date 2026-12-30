export { addServerEntry }

import type { BuilderContext } from '@angular-devkit/architect'
import type { PluginBuild } from 'esbuild'
import { globSync, mkdtempSync, rmSync, watch, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { assert } from '../../utils/assert.js'
import { javaScriptFileExtensionPattern } from '../../utils/isScriptFile.js'
import { toPosixPath } from '../../utils/path.js'
import { toFileKey } from '../../utils/toFileKey.js'
import { TELEFUNC_SCRIPT_RE } from '../shared/fileSelectors.js'
import { getServerEntryCode } from '../shared/getServerEntryCode.js'

async function addServerEntry(
  build: PluginBuild,
  context: BuilderContext,
  isDev: boolean,
  browserFiles: Promise<ReadonlySet<string>>,
) {
  const root = toPosixPath(context.workspaceRoot)
  assert(context.target)
  const project = await context.getProjectMetadata(context.target)
  assert(typeof project.root === 'string')
  const source = project.sourceRoot ?? join(project.root, 'src')
  assert(typeof source === 'string')
  const cwd = join(root, source)

  // Angular watches esbuild's input files, but ignores watchDirs.
  const dir = mkdtempSync(join(tmpdir(), 'telefunc-'))
  const entry = join(dir, 'files.telefunc-entry')
  build.initialOptions.inject ??= []
  build.initialOptions.inject.push(entry)
  build.onDispose(() => rmSync(dir, { recursive: true, force: true }))
  writeFileSync(entry, '')
  if (isDev) {
    const watcher = watch(cwd, { recursive: true }, (event, name) => {
      if (event === 'rename' && name && TELEFUNC_SCRIPT_RE.test(name)) writeFileSync(entry, '')
    })
    build.onDispose(() => watcher.close())
  }

  // Angular caches JavaScript inputs even when the browser's imports change.
  build.onLoad({ filter: /\.telefunc-entry$/ }, async () => {
    const files = globSync(`**/*.telefunc.${javaScriptFileExtensionPattern}`, {
      cwd,
      exclude: ['**/{node_modules,dist,build,test,tests,__tests__}/**', '**/*.{spec,test}.telefunc.*'],
    })
    const ids = new Set(await browserFiles)
    for (const file of files) ids.add(toPosixPath(join(cwd, file)))
    const imports = [...ids].sort().map((id) => {
      return `${JSON.stringify(toFileKey(id, root))}: () => import(${JSON.stringify(id)})`
    })
    const filesCode = `const telefuncFiles = { isDev: ${isDev}, telefuncFilesGlob: { ${imports.join(',')} } };`
    return { contents: getServerEntryCode(filesCode), loader: 'js', resolveDir: root }
  })
}
