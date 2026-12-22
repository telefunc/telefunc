import type { Server as HttpServer } from 'node:http'
import { Hono } from 'hono'
import vike from '@vikejs/hono'
import { Telefunc } from 'telefunc/node'
import { Telefunc as TelefuncBun } from 'telefunc/bun'
import { Telefunc as TelefuncDeno } from 'telefunc/deno'
import { runServerAction } from './server-actions'

// `pnpm preview:bun` and `pnpm preview:deno` serve the same build through Telefunc's Bun and Deno adapters.
const tfBun = 'Bun' in globalThis ? new TelefuncBun() : undefined
const tfDeno = 'Deno' in globalThis ? new TelefuncDeno() : undefined
const tf = tfBun || tfDeno ? undefined : new Telefunc()
const app = new Hono()
vike(app)

// On Bun and Deno, their adapter answered the request before it reached the app.
app.all('/_telefunc', async (c) => (tf && (await tf.serve({ request: c.req.raw }))) ?? c.text('Not found', 404))

app.post('/api/server-action', (c) => {
  const key = c.req.query('key') ?? ''
  return runServerAction(key) ? c.json({ ok: true }) : c.json({ ok: false, reason: `no action ${key}` }, 404)
})

type RuntimeRequest = Request & {
  runtime?: {
    bun?: { server: Parameters<TelefuncBun['serve']>[0]['server'] }
    deno?: { info: Parameters<TelefuncDeno['serve']>[0]['info'] }
  }
}

async function fetch(request: RuntimeRequest): Promise<Response | undefined> {
  const { runtime } = request
  if (tfBun && runtime?.bun) {
    const response = await tfBun.serve({ request, server: runtime.bun.server })
    // Telefunc's own WebSocket handshake (`?_telefunc=ws`) is answered by Bun, once upgraded.
    const upgraded =
      request.headers.get('upgrade') === 'websocket' && new URL(request.url).searchParams.get('_telefunc') === 'ws'
    if (response || upgraded) return response
  }
  if (tfDeno && runtime?.deno) {
    const response = await tfDeno.serve({ request, info: runtime.deno.info })
    if (response) return response
  }
  return app.fetch(request)
}

export default {
  fetch,
  prod: {
    port: 3000,
    ...(tfBun ? { bun: { websocket: tfBun.websocket } } : {}),
    onCreate(server: { node?: { server?: HttpServer } }) {
      tf?.installWebSocket(server)
    },
  },
}
