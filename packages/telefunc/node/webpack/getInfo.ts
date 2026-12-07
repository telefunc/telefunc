export { getInfo }
export { getRoot }

import type { Loader, Compiler } from './types.js'
import { assert } from '../../utils/assert.js'

function getInfo(loader: Loader): { id: string; root: string; isClientSide: boolean; isDev: boolean } {
  // Next.js also has an 'edge-server' compiler
  assert(
    loader._compiler.name === 'client' || loader._compiler.name === 'server' || loader._compiler.name === 'edge-server',
  )
  const isClientSide = loader._compiler.name === 'client'
  const root = getRoot(loader._compiler)
  assert(typeof loader.resource === 'string')
  const id = loader.resource
  assert(loader.mode === 'production' || loader.mode === 'development')
  const isDev = loader.mode === 'development'
  return { id, root, isClientSide, isDev }
}

function getRoot(compiler: Compiler): string {
  assert(typeof compiler.context === 'string')
  const root = compiler.context
  return root
}
