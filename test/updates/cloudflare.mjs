export { cloudflare }

import assert from 'node:assert/strict'
import { join } from 'node:path'
import { build } from 'esbuild'
import { Miniflare } from 'miniflare'

async function cloudflare(old, next, roomVersion) {
  const [released, candidate] = await Promise.all([bundle(old), bundle(next)])
  const rooms = new Map()
  for (const [stage, worker] of [
    ['published', released],
    ['updated', candidate],
    ['rollback', released],
    ['updated-again', candidate],
  ]) {
    console.log('Durable Objects', stage)
    const mf = new Miniflare({
      workers: [worker],
      resourcePersistencePath: join(old, 'storage'),
      cf: false,
      telemetry: { enabled: false },
    })
    try {
      rooms.set(stage, { title: stage })
      const schemas = new Map()
      for (const [id, expected] of rooms) {
        const response = await mf.dispatchFetch('http://app/', { method: 'POST', body: JSON.stringify({ id, stage }) })
        assert.equal(response.status, 200)
        const { meta, schema, version } = await response.json()
        if (stage === 'updated-again') assert.equal(version, roomVersion)
        assert.deepEqual(meta, expected)
        expected.last = stage
        schemas.set(id, schema)
      }
      if (stage === 'updated-again') {
        const fresh = schemas.get(stage)
        assert(fresh.some((table) => table.name === 'head'))
        for (const [id, schema] of schemas) assert.deepEqual(schema, fresh, id)
      }
    } finally {
      await mf.dispose()
    }
  }
}

async function bundle(dir) {
  const result = await build({
    entryPoints: [join(dir, 'worker.mjs')],
    bundle: true,
    write: false,
    format: 'esm',
    platform: 'neutral',
    conditions: ['workerd', 'worker', 'import'],
    mainFields: ['module', 'main'],
    external: ['cloudflare:*', 'node:*'],
    define: { 'process.env.NODE_ENV': '"production"' },
  })
  const modules = { 'worker.js': { type: 'esm', contents: result.outputFiles[0].text } }
  return {
    config: {
      name: 'app',
      compatibilityDate: '2026-12-17',
      manifest: { mainModule: 'worker.js', modulesRoot: dir, modules },
      exports: { TelefuncDurableObject: { type: 'durable-object', storage: 'sqlite' } },
    },
  }
}
