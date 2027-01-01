import express from 'express'
import cors from 'cors'
import { shield } from 'telefunc'
import { Telefunc } from 'telefunc/node'

const telefunctions = {
  hello: shield({ name: shield.type.string }, async ({ name }) => {
    return { message: `Welcome ${name}` }
  }),
}

const app = express()
const telefunc = new Telefunc({ telefunctions })

app.use(cors())
app.all('/_telefunc', async (req, res, next) => {
  const isHandled = await telefunc.serve({ req, res })
  if (!isHandled) next()
})

app.listen(3000, () => console.log('Server running at http://localhost:3000'))
