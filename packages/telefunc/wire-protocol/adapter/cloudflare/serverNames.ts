export { sessionOf, serverOf }

// A server that takes messages from other Durable Objects is one run of a session Durable
// Object, `<the object's id>.<a random id of the run>`, and each connection it opens is
// `<the server>.<its number in the run>`.

/** The id of the session Durable Object that a server, or a connection of it, is of. */
function sessionOf(name: string): string {
  return name.slice(0, name.indexOf('.'))
}

/** The server a connection is of. */
function serverOf(connection: string): string {
  return connection.slice(0, connection.lastIndexOf('.'))
}
