export { getInfo }
export { getRoot }

import type { Loader, Compiler } from './types.js'
import { assert } from '../../utils/assert.js'

function getInfo(loader: Loader): {
  id: string
  root: string
  isClientSide: boolean
  isServerSide: boolean
  isDev: boolean
} {
  // Next.js also has an 'edge-server' compiler; child compilers (e.g. Workbox InjectManifest) use their own names
  const { name } = loader._compiler
  const isClientSide = name === 'client'
  const isServerSide = name === 'server' || name === 'edge-server'
  const root = getRoot(loader._compiler)
  assert(typeof loader.resource === 'string')
  const id = loader.resource
  assert(loader.mode === 'production' || loader.mode === 'development')
  const isDev = loader.mode === 'development'
  return { id, root, isClientSide, isServerSide, isDev }
}

function getRoot(compiler: Compiler): string {
  assert(typeof compiler.context === 'string')
  const root = compiler.context
  return root
}
