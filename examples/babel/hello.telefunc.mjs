export { hello }

import { shield } from 'telefunc'
import { z } from 'zod'

const hello = shield({ name: z.string() }, async function ({ name }) {
  const message = `Welcome ${name}`
  return { message }
})
