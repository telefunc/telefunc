export { onCreateAccount }

import { shield } from 'telefunc'
import { z } from 'zod'
import { UserModel } from '#app/db'

const onCreateAccount = shield(z.string(), async function (name) {
  UserModel.add(name)
  const users = UserModel.getAll()
  const userList = Object.values(users)
  return userList
})
