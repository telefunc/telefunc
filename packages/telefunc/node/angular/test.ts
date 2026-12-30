export { builder as default }

import { fileURLToPath } from 'node:url'
import { createBuilder, type Builder } from '@angular-devkit/architect'
import { executeUnitTestBuilder, type UnitTestBuilderOptions } from '@angular/build'
import { telefunc } from './plugin.js'

const builder: Builder = createBuilder<UnitTestBuilderOptions>((options, context) => {
  if (options.runner === 'vitest' && options.runnerConfig === false) {
    options.runnerConfig = fileURLToPath(new URL('./vitest.js', import.meta.url))
  }
  const codePlugins = [telefunc(context, true)]
  return executeUnitTestBuilder(options, context, { codePlugins })
})
