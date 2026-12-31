export { YourName }

import { useState, type FormEvent } from 'react'
import { LIMITS } from './limits'
import type { Session } from './session'
import { rememberName } from './visitor'

function YourName({ session: { me, doc } }: { session: Session }) {
  const [notice, setNotice] = useState('')

  async function rename(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const name = String(new FormData(event.currentTarget).get('name')).trim()
    if (name === '' || name === me.meta.name) return
    try {
      await me.updateMeta({ name })
    } catch {
      return setNotice('Someone here has this name, or it has characters nobody can read.')
    }
    setNotice('Name saved')
    rememberName(me.meta.name)
    // y-codemirror.next draws a new name only on a new caret, so this one goes until you write again.
    doc.awareness(me).setLocalStateField('cursor', null)
  }

  return (
    <form onSubmit={rename}>
      <label htmlFor="name">Your name</label>
      <div>
        <input
          id="name"
          name="name"
          defaultValue={me.meta.name}
          maxLength={LIMITS.nameLength}
          autoComplete="nickname"
          required
          onChange={() => setNotice('')}
        />
        <button type="submit">Save</button>
      </div>
      <span role="status">{notice}</span>
    </form>
  )
}
