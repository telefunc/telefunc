export { createStamps, drawStamp }

/** How many colors there are from ink to light */
const COLORS = 17
/** The side of an arrow's stamp */
const SIZE = 18

/** The arrow in each color, side by side: a graphics card copies pictures much faster than it draws lines */
function createStamps(scale: number, ink: string, light: string) {
  const side = Math.ceil(SIZE * scale)
  const canvas = new OffscreenCanvas(side * COLORS, side)
  const context = canvas.getContext('2d')
  if (!context) return
  context.scale(side / SIZE, side / SIZE)
  context.lineWidth = 2.1
  context.lineCap = 'round'
  context.lineJoin = 'round'
  for (let i = 0; i < COLORS; i++) {
    context.strokeStyle = `color-mix(in srgb, ${light} ${(100 * i) / (COLORS - 1)}%, ${ink})`
    context.stroke(new Path2D('M6.1 3.7 11.9 9 6.1 14.3'))
    context.translate(SIZE, 0)
  }
  // An image is drawn faster than a canvas.
  return canvas.transferToImageBitmap()
}

/** Draws an arrow around the origin. `light` is from 0 to 1. */
function drawStamp(context: CanvasRenderingContext2D, stamps: ImageBitmap | undefined, light: number) {
  if (!stamps) return
  const side = stamps.height
  context.drawImage(stamps, Math.round(light * (COLORS - 1)) * side, 0, side, side, -SIZE / 2, -SIZE / 2, SIZE, SIZE)
}
