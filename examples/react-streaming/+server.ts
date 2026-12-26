import { Hono } from 'hono'
import vike from '@vikejs/hono'
import { Telefunc } from 'telefunc/node'

const app = new Hono()
const telefunc = new Telefunc()

vike(app)
app.all('/_telefunc', async (c) => {
  const response = await telefunc.serve({ request: c.req.raw })
  return response ?? c.notFound()
})

export default {
  fetch: app.fetch,
  port: 3000,
}
