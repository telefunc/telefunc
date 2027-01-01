export { databaseKey, ormKey, select }

const databaseKey = 'docpress:choice:databases'
const ormKey = 'docpress:choice:orms'

function select(key: string, value: string) {
  localStorage.setItem(key, value)
  window.dispatchEvent(new StorageEvent('storage', { key }))
}
