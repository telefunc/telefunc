# `@telefunc/yjs`

Yjs support for Telefunc — return a Yjs document from a telefunction and sync it across browsers and servers.

## Install

```sh
npm install @telefunc/yjs @telefunc/room yjs y-protocols
```

The Telefunc bundler plugin (Vite or Next.js) detects `@telefunc/yjs` in your dependencies and registers it automatically. On each side the plugin doesn't compile (for example a NestJS server), add the corresponding import: `import '@telefunc/yjs/server'` in your server entry and `import '@telefunc/yjs/client'` in your client entry.

## Usage

A document lives in a [room](https://telefunc.com/room). Open it there, and say how your app loads and saves it:

```ts
// Editor.telefunc.ts
// Environment: server

import { Room } from '@telefunc/room'
import { Doc } from '@telefunc/yjs'
import { Abort } from 'telefunc'
// https://telefunc.com/authentication#3-use-it-in-your-functions
import { getSignedInUser } from './getSignedInUser'

export async function onOpenDoc(docId: string) {
  const user = getSignedInUser()
  if (!(await canOpen(user, docId))) throw Abort()

  const room = await Room.getOrCreate(`doc:${docId}`)
  const doc = await Doc.open({
    room,
    name: 'text',
    load: () => db.docs.getBytes(docId), // Returns null for a new document
    save: (bytes) => db.docs.updateBytes(docId, bytes), // Updates the existing row
  })
  Doc.allow(doc, { edit: await canEdit(user, docId) })
  return { doc }
}
```

On the page, `doc` is a Yjs `Y.Doc`:

```ts
// Editor.ts
// Environment: client

import { close } from 'telefunc/client'
import { onOpenDoc } from './Editor.telefunc'

export async function mountEditor(docId: string) {
  const { doc } = await onOpenDoc(docId)
  const text = doc.getText('content')

  render(text.toString())
  text.observe(() => render(text.toString()))

  return () => close(doc) // Send the last edits when the editor closes
}
```

A document is read-only on the page unless you allow edits with `Doc.allow()`. If a rule throws `Abort(reason)`, everything the telefunction returned to that page closes with that reason.

Before you delete a document, call `await Doc.close({ room: 'doc:42', name: 'text' })` with the ID of its room. It saves the last edits and closes the document for everyone. If they can't be saved, it throws, and the document stays open. `Room.close('doc:42')` does the same for all documents of a room, and closes the room too.

See [telefunc.com/yjs](https://telefunc.com/yjs) for carets, permissions, reconnecting and running on multiple servers.
