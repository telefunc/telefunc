export { refuseUpgrade }

import type { Duplex } from 'node:stream'

function refuseUpgrade(socket: Duplex, status: '400 Bad Request' | '404 Not Found'): void {
  // Node removed its own 'error' listener before emitting 'upgrade': a client reset would crash the server.
  socket.on('error', () => socket.destroy())
  socket.once('finish', socket.destroy)
  socket.end(`HTTP/1.1 ${status}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`)
}
