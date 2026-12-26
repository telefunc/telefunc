// Telefunc itself takes messages of up to 32 MB, as many as come.
export { metered, SocketMeter }

import { bytesPerSecond, LIMITS } from './limits'

/** `request`, which fails once it sends more than one page may. */
function metered(request: Request): Request {
  if (!request.body) return request
  const maySend = bytesPerSecond(LIMITS.bytesPerSecond)
  const meter = new TransformStream<Uint8Array, Uint8Array>({
    transform(chunk, controller) {
      if (maySend(chunk.byteLength)) controller.enqueue(chunk)
      else controller.error(new Error('Too much at once'))
    },
  })
  return new Request(request, { body: request.body.pipeThrough(meter) })
}

/** Counts what each WebSocket sends. */
class SocketMeter {
  private readonly meters = new WeakMap<WebSocket, (bytes: number) => boolean>()

  accepts(socket: WebSocket, message: string | ArrayBuffer): boolean {
    const maySend = this.meters.get(socket) ?? bytesPerSecond(LIMITS.bytesPerSecond)
    this.meters.set(socket, maySend)
    return maySend(Math.max(new Blob([message]).size, LIMITS.messageBytes))
  }
}
