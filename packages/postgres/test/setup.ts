export { setup, docker, start, address }

import { execFileSync } from 'node:child_process'
import { setTimeout as sleep } from 'node:timers/promises'
import type { TestProject } from 'vitest/node'

type Store = { id: string; version: string; host: string }

declare module 'vitest' {
  export interface ProvidedContext {
    postgresStores: Store[]
    postgresRun: string
  }
}

function docker(...args: string[]) {
  return execFileSync('docker', args, { encoding: 'utf8' }).trim()
}

async function setup(project: TestProject) {
  const label = `dev.telefunc.postgres.run=${crypto.randomUUID()}`
  const stores: Store[] = []
  function remove() {
    const ids = docker('ps', '-aq', '--filter', `label=${label}`)
    if (ids) docker('rm', '-fv', ...ids.split('\n'))
  }
  try {
    for (const version of ['14', '18', '19']) {
      stores.push(await start(label, version))
    }
    project.provide('postgresStores', stores)
    project.provide('postgresRun', label)
    return remove
  } catch (error) {
    remove()
    throw error
  }
}

async function start(label: string, version: string) {
  const id = docker('run', '-d', '--label', label, '-e', 'POSTGRES_PASSWORD=test', `postgres:${version}`)
  return { id, version, host: await address(id) }
}

async function address(id: string) {
  const host = docker('inspect', '--format', '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}', id)
  for (let tries = 0; ; tries++) {
    try {
      docker('exec', id, 'pg_isready', '-h', '127.0.0.1')
      break
    } catch (error) {
      if (tries > 100) throw error
      await sleep(100)
    }
  }
  return host
}
