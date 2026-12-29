'use client'

export { TodoList }

import { useState } from 'react'
import { onNewTodo } from './TodoList.telefunc'

function TodoList({ todoItemsInitial }: { todoItemsInitial: { text: string }[] }) {
  const [todoItems, setTodoItems] = useState(todoItemsInitial)
  const addTodo = async (text: string) => {
    const { todoItems } = await onNewTodo({ text })
    setTodoItems(todoItems)
  }
  return (
    <>
      <ul>
        {todoItems.map((todoItem, i) => (
          <li key={i}>{todoItem.text}</li>
        ))}
        <li>
          <form action={(formData) => void addTodo(String(formData.get('text')))}>
            <input type="text" name="text" /> <button type="submit">Add to-do</button>
          </form>
        </li>
      </ul>
    </>
  )
}
