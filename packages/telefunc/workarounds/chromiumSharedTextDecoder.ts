// Chromium's TextDecoder rejects views backed by SharedArrayBuffer.
// TODO: remove once https://issues.chromium.org/issues/40102463 is released
export { chromiumSharedTextDecoderInput }

function chromiumSharedTextDecoderInput(bytes: Uint8Array): Uint8Array {
  const { buffer } = bytes
  if (!(buffer instanceof ArrayBuffer) && Object.prototype.toString.call(buffer) === '[object SharedArrayBuffer]') {
    return new Uint8Array(bytes)
  }
  return bytes
}
