import { createServer } from 'node:http'
import { resolve } from 'node:path'
import { Readable } from 'node:stream'
import { config } from 'telefunc'
import { Telefunc } from 'telefunc/node'

config.disableNamingConvention = true
if (process.env.TELEFUNC_MANUAL_FILES === '1') {
  config.root = resolve('../..', 'manual')
  config.telefuncFiles = [resolve(config.root, 'hello.telefunc.ts')]
  config.telefuncUrl = '/api/_telefunc'
}

const telefunc = new Telefunc()

const server = createServer(async (req, res) => {
  if (await telefunc.serve({ req, res })) return
  res.statusCode = 404
  res.end('Not found')
})
telefunc.installWebSocket(server)
server.listen(3000, () => console.log('Server running at http://localhost:3000'))
