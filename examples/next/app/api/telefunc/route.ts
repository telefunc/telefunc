import { Telefunc } from 'telefunc/node'
import { getUser } from '../../../auth/getUser'

const telefunc = new Telefunc()

async function handler(request: Request) {
  const context = { user: getUser() }
  const response = await telefunc.serve({ request, context })
  return response ?? new Response('Not found', { status: 404 })
}
export { handler as GET, handler as POST }
