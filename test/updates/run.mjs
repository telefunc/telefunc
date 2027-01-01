import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { cpSync, existsSync, mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { cloudflare } from './cloudflare.mjs'

const packs = process.env.TELEFUNC_RELEASE_PACKS
const releases = await published()
if (releases.length === 0) {
  console.log('Telefunc 0.5.0 is not on npm yet. No published version to compare with.')
  process.exit(0)
}

const root = mkdtempSync(join(tmpdir(), 'telefunc-updates-'))
try {
  const packages = []
  for (const dir of readdirSync('packages')) {
    const cwd = join('packages', dir)
    const { name } = JSON.parse(readFileSync(join(cwd, 'package.json'), 'utf8'))
    packages.push(name)
    run('pnpm', ['pack', '--pack-destination', root], { cwd })
  }
  const next = install('next', tarballs(root))
  for (const [index, release] of releases.entries()) {
    console.log('Testing updates from', release)
    let specs
    if (packs) specs = tarballs(release)
    else specs = packages.map((name) => `${name}@${release}`)
    const old = install('published-' + index, specs)
    await migrations(old, next)
    stores(old, next)
    await cloudflare(old, next)
  }
} finally {
  rmSync(root, { recursive: true, force: true })
}

async function published() {
  if (packs) return [resolve(packs)]
  const response = await fetch('https://registry.npmjs.org/telefunc')
  assert(response.ok, response.statusText)
  const { versions } = await response.json()
  const stable = Object.keys(versions).filter((v) => /^0\.5\.\d+$/.test(v))
  stable.sort((a, b) => a.localeCompare(b, 'en', { numeric: true }))
  if (stable.length < 2) return stable
  return [stable[0], stable.at(-1)]
}

function tarballs(dir) {
  return readdirSync(dir)
    .filter((file) => file.endsWith('.tgz'))
    .map((file) => join(dir, file))
}

function install(folder, specs) {
  const cwd = join(root, folder)
  cpSync(join(import.meta.dirname, 'app'), cwd, { recursive: true })
  run('pnpm', ['add', '--ignore-scripts', '--package-import-method=copy', '--fetch-retries=0', ...specs], { cwd })
  return cwd
}

async function migrations(old, next) {
  for (const dir of ['postgres/dist', 'room/dist/cloudflare']) {
    const path = `node_modules/@telefunc/${dir}/migrations/index.js`
    // The local tarballs from before 0.5.0 have no migrations.
    if (packs && existsSync(join(old, path)) === false) continue
    const released = await import(join(old, path))
    const message = `${dir}: restore the released migrations and add a new one.`
    assert(existsSync(join(next, path)), message)
    const candidate = await import(join(next, path))
    for (const [name, sql] of Object.entries(released)) {
      assert.deepEqual(candidate[name]?.slice(0, sql.length), sql, `${name}: ${message}`)
    }
  }
}

function stores(old, next) {
  const project = 'updates-' + crypto.randomUUID()
  const compose = (...args) => run('docker', ['compose', '-p', project, ...args], { cwd: import.meta.dirname })
  const address = (service) =>
    run('docker', [
      'inspect',
      '-f',
      '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}',
      compose('ps', '-q', service),
    ])
  try {
    compose('up', '-d', '--wait', '--wait-timeout', '60')
    const env = { ...process.env, PGHOST: address('postgres'), REDIS_HOST: address('redis') }
    for (const [backend, client] of [
      ['redis', old],
      ['postgres', next],
    ]) {
      console.log(backend, 'with client from', client)
      run(process.execPath, [join(client, 'update.mjs'), old, next, backend], {
        env,
        cwd: old,
        stdio: 'inherit',
        timeout: 45_000,
      })
    }
  } finally {
    compose('down', '-v')
  }
}

function run(cmd, args, options) {
  return execFileSync(cmd, args, { encoding: 'utf8', ...options })?.trim()
}
