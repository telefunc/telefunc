export { builder as default }

import { createBuilder, type Builder } from '@angular-devkit/architect'
import { executeDevServerBuilder, type DevServerBuilderOptions } from '@angular/build'
import { telefunc } from './plugin.js'

const builder: Builder = createBuilder<DevServerBuilderOptions>((options, context) => {
  const buildPlugins = [telefunc(context, true)]
  return executeDevServerBuilder(options, context, { buildPlugins })
})
