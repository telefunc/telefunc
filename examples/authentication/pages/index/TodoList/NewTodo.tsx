import React from 'react'
import { onNewTodo, onClear } from './NewTodo.telefunc'
import { TextInputForm, useFocusInput } from '#app/components/forms/TextInputForm'
import { TodoItem } from '#app/db'

export { NewTodo }

function NewTodo({ onTodoListUpdate }: { onTodoListUpdate: (todoItems: TodoItem[]) => void }) {
  const focusInput = useFocusInput()
  return (
    <TextInputForm
      onSubmit={async (text) => {
        const todoItems = await onNewTodo({ text })
        onTodoListUpdate(todoItems)
      }}
      submitButtonText="Add To-do"
      focusInput={focusInput}
    >
      <button
        type="button"
        onClick={async () => {
          const todoItems = await onClear()
          onTodoListUpdate(todoItems)
          focusInput()
        }}
      >
        Clear All
      </button>
    </TextInputForm>
  )
}
