export { onCreateAccount }

import { UserModel } from '#app/db'

async function onCreateAccount(name: string) {
  UserModel.add(name)
  const users = UserModel.getAll()
  const userList = Object.values(users)
  return userList
}
