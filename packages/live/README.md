# `@telefunc/live`

Live database queries for Telefunc — end a Prisma 8, Drizzle or Kysely read with `.live()`, and every client showing its rows refetches them when a write changes them.

## Install

```sh
npm install @telefunc/live
```

Wrap your database where your app creates it:

```ts
// prisma/db.ts
// Environment: server

import postgres from '@prisma/orm-postgres/runtime'
import { contractFromJson } from '@prisma/orm-postgres/static'
import { livePrisma } from '@telefunc/live/prisma/postgres'
import pg from 'pg'
import type { Contract } from './contract.d.js'
import contractJson from './contract.json' with { type: 'json' }

const contract = contractFromJson<Contract>(contractJson)
const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL })

export const db = livePrisma(postgres({ contract, pg: pool }), pool)
```

It works with Prisma 8, Drizzle and Kysely on Postgres and SQLite, and with Drizzle and Kysely on Cloudflare D1.

## Usage

End a read with `.live()` in a telefunction, and pass the telefunction to `watch()` on the client:

```ts
// TodoList.telefunc.ts
// Environment: server

import { Abort, getContext } from 'telefunc'
import { db } from './prisma/db'

export async function onGetTodos() {
  const { user } = getContext()
  if (!user) throw Abort()
  return await db.orm.public.Todo.where({ userId: user.id }).all().live()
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
