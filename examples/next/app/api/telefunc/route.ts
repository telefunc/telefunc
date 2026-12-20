import { serve } from 'telefunc'
import { getUser } from '../../../auth/getUser'

async function handler(request: Request) {
  const context = { user: getUser() }
  const httpResponse = await serve({ request, context })
  return new Response(httpResponse.body, {
    status: httpResponse.statusCode,
    headers: httpResponse.headers,
  })
}
export { handler as GET, handler as POST }
