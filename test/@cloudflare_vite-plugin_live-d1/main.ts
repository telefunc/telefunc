import { onAddTodo, onNotes, onSetup, onShard, onTodos } from './todos.telefunc'

const [shard] = await Promise.all([onShard(), onSetup()])
elementOf('#shard').textContent = shard
elementOf('#add').addEventListener('click', () => {
  void onAddTodo(elementOf<HTMLInputElement>('#text').value)
})
await Promise.all([show('#todos', onTodos), show('#notes', onNotes)])

/** Shows the rows in the element `id`, with how often they were fetched. */
async function show(id: string, telefunction: typeof onTodos) {
  const list = elementOf(id)
  const rows = await telefunction()
  let fetches = 0
  const render = () => {
    list.textContent = rows.data.map((row) => row.text).join(', ')
    list.dataset.fetches = String(++fetches)
  }
  rows.onChange(render)
  render()
}

/** The element of `index.html` that `selector` finds. */
function elementOf<E extends HTMLElement = HTMLElement>(selector: string): E {
  const element = document.querySelector<E>(selector)
  if (!element) throw new Error(`index.html has no ${selector}`)
  return element
}
