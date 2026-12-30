export { builder as default }

import { createBuilder, type Builder } from '@angular-devkit/architect'
import { buildApplication, type ApplicationBuilderOptions } from '@angular/build'
import { toPosixPath } from '../../utils/path.js'
import { closeCompiler } from '../shared/transformer/shields/compiler/compilers.js'
import { telefunc } from './plugin.js'

const builder: Builder = createBuilder<ApplicationBuilderOptions>(async function* (options, context) {
  const codePlugins = [telefunc(context, Boolean(options.watch))]
  try {
    yield* buildApplication(options, context, { codePlugins })
  } finally {
    await closeCompiler(toPosixPath(context.workspaceRoot))
  }
})
