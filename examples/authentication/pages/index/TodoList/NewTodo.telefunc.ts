export { onNewTodo }
export { onClear }

import { TodoModel, TodoItem } from '#app/db'
import { getUser } from '#app/auth/getUser'

async function onNewTodo(todoItemNew: TodoItem): Promise<TodoItem[]> {
  const user = getUser()
  TodoModel.add(user.id, todoItemNew)
  const todoItems = TodoModel.getAll(user.id)
  return todoItems
}

async function onClear() {
  const user = getUser()
  TodoModel.deleteAll(user.id)
}
