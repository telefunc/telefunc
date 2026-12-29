import type { User } from './User'

export { someFunc as onLoad }

const someFunc = async ({ name }: User) => {
  const message = 'Welcome ' + name
  return { message }
}
