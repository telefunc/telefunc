export { getInfo }

import type { Loader } from './types.js'
import { assert } from '../../utils/assert.js'

function getInfo(loader: Loader): {
  id: string
  root: string
  isClientSide: boolean
  isServerSide: boolean
  isDev: boolean
} {
  // Child compilers (e.g. Workbox InjectManifest) use their own names
  const { name } = loader._compiler
  const isClientSide = name === 'client'
  const isServerSide = name === 'server'
  const root = loader._compiler.context
  assert(typeof root === 'string')
  assert(typeof loader.resource === 'string')
  const id = loader.resource
  return { id, root, isClientSide, isServerSide, isDev: loader.mode === 'development' }
}
