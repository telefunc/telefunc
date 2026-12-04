import { execFileSync } from 'node:child_process'
import { mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { preview } from 'vite'

// Chromium streams fetch bodies over HTTP/2. Let Vite serve HTTPS with a certificate for this run.
const directory = mkdtempSync(join(tmpdir(), 'telefunc-uplink-'))
const key = join(directory, 'key.pem')
const cert = join(directory, 'cert.pem')
let https
try {
  execFileSync(
    'openssl',
    [
      'req',
      '-x509',
      '-newkey',
      'ec',
      '-pkeyopt',
      'ec_paramgen_curve:P-256',
      '-nodes',
      '-subj',
      '/CN=localhost',
      '-days',
      '1',
      '-keyout',
      key,
      '-out',
      cert,
    ],
    { stdio: 'ignore' },
  )
  https = { key: readFileSync(key), cert: readFileSync(cert) }
} finally {
  rmSync(directory, { recursive: true, force: true })
}
const server = await preview({ preview: { https, port: 3000, strictPort: true } })
server.printUrls()
