import { onAddTodo, onNotes, onSetup, onShard, onTodos } from './todos.telefunc'

const [shard] = await Promise.all([onShard(), onSetup()])
document.querySelector('#shard')!.textContent = shard
document.querySelector('#add')!.addEventListener('click', () => {
  void onAddTodo(document.querySelector<HTMLInputElement>('#text')!.value)
})
await Promise.all([show('#todos', onTodos), show('#notes', onNotes)])

/** Shows the rows in the element `id`, with how often they were fetched. */
async function show(id: string, telefunction: typeof onTodos) {
  const list = document.querySelector<HTMLElement>(id)!
  const rows = await telefunction()
  let fetches = 0
  const render = () => {
    list.textContent = rows.data.map((row) => row.text).join(', ')
    list.dataset.fetches = String(++fetches)
  }
  rows.onChange(render)
  render()
}
