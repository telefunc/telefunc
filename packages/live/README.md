# `@telefunc/live`

Live database queries for Telefunc — end a Drizzle, Kysely or Prisma 8 read with `.live()`, and every client showing its rows refetches them when a write changes them.

## Install

```sh
npm install @telefunc/live
```

Wrap your database where your app creates it:

```ts
// database.ts
// Environment: server

import { drizzle } from 'drizzle-orm/node-postgres'
import { liveDrizzle } from '@telefunc/live/drizzle/postgres'
import pg from 'pg'

export const db = liveDrizzle(drizzle({ client: new pg.Pool({ connectionString }) }))
```

It works with Postgres, SQLite and Cloudflare D1.

## Usage

End a read with `.live()` in a telefunction, and pass the telefunction to `watch()` on the client:

```ts
// TodoList.telefunc.ts
// Environment: server

import { Abort, getContext } from 'telefunc'
import { eq } from 'drizzle-orm'
import { db } from './database'
import { todos } from './schema'

export async function onGetTodos() {
  const { user } = getContext()
  if (!user) throw Abort()
  return await db.select().from(todos).where(eq(todos.userId, user.id)).live()
}
```

```tsx
// TodoList.tsx
// Environment: client

import { useQuery } from '@tanstack/react-query'
import { watch } from '@telefunc/live/tanstack-query'
import { onGetTodos } from './TodoList.telefunc'

function TodoList({ userId }: { userId: number }) {
  const { data: todos } = useQuery({
    queryKey: ['todos', userId],
    queryFn: watch(onGetTodos),
  })
  return <ul>{todos?.map((todo) => <li key={todo.id}>{todo.text}</li>)}</ul>
}
```

See [telefunc.com/live](https://telefunc.com/live) for the full documentation.
