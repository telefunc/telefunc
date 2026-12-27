export { createPrismaDatabase }

import type { PGlite } from '@electric-sql/pglite'
import { PGLiteSocketServer } from '@electric-sql/pglite-socket'
import { Collection } from '@prisma/orm-postgres/orm-client'
import postgres from '@prisma/orm-postgres/runtime'
import { contractFromJson } from '@prisma/orm-postgres/static'
import { derived, type Live } from '@telefunc/live'
import { livePrisma } from '@telefunc/live/prisma/postgres'
import pg from 'pg'
import contractJson from './prisma-contract.json'
import type { Database } from '.'
import { ROLL_BACK, rolledBack } from './rollBack'

// `prisma contract emit` also writes the contract's types, which aren't checked in: the rows are typed here.
type Todo = { id: number; text: string; notes: Note[] }
type Note = { id: number; text: string; todoId: number | null }

// An app can give its models collection classes of its own.
class NoteCollection extends Collection<any, 'Note'> {}

async function createPrismaDatabase(pglite: PGlite): Promise<Database> {
  // Prisma connects through a `pg.Pool`: PGlite answers the Postgres protocol on a free port, one session at a time.
  const server = new PGLiteSocketServer({ db: pglite, port: 0 })
  await server.start()
  const pool = new pg.Pool({ connectionString: `postgres://postgres@${server.getServerConn()}/postgres`, max: 1 })
  // The tables are made with SQL, so Prisma's signature of the contract isn't in the database.
  const client = postgres({
    contract: contractFromJson(contractJson),
    pg: pool,
    collections: { Note: NoteCollection },
    verifyContractSignature: false,
  })
  const db = livePrisma(client, pool)
  const orm = (from: { orm: any }) => from.orm.public
  return {
    async getTodos() {
      return texts(
        await orm(db)
          .Todo.orderBy((todo: any) => todo.id.asc())
          .all()
          .live(),
      )
    },
    async getFirstTodos() {
      return texts(
        await orm(db)
          .Todo.orderBy((todo: any) => todo.id.asc())
          .limit(2)
          .all()
          .live(),
      )
    },
    async getNotesOf(todoId) {
      return texts(
        await orm(db)
          .Note.where((note: any) => note.todoId.eq(todoId))
          .orderBy((note: any) => note.id.asc())
          .all()
          .live(),
      )
    },
    async getTodosWithNotes() {
      const rows: Live<Todo[]> = await orm(db)
        .Todo.include('notes')
        .orderBy((todo: any) => todo.id.asc())
        .all()
        .live()
      return derived(() =>
        rows.data.flatMap((todo) =>
          todo.notes.length === 0 ? [`${todo.text}: -`] : todo.notes.map((note) => `${todo.text}: ${note.text}`),
        ),
      )
    },
    async addTodo(text) {
      await orm(db).Todo.create({ text })
    },
    async addNote(todoId, text) {
      await orm(db).Note.create({ text, todoId })
    },
    async addTodoAndNote(text) {
      await db.transaction(async (tx: { orm: any }) => {
        const todo = (await orm(tx).Todo.create({ text })) as Todo
        await orm(tx).Note.create({ text, todoId: todo.id })
      })
    },
    async addTodoThenRollBack(text) {
      await db
        .transaction(async (tx: { orm: any }) => {
          await orm(tx).Todo.create({ text })
          throw ROLL_BACK
        })
        .catch((err: unknown) => rolledBack(err))
    },
  }
}

function texts(rows: Live<{ text: string }[]>): Live<string[]> {
  return derived(() => rows.data.map((row) => row.text))
}
