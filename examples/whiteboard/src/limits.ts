/** What a public board may hold. How often a visitor may open one is in `cloudflare.config.ts`. */
export const LIMITS = {
  /** People on one board at a time */
  people: 24,
  /** The size of a board: about 1,500 shapes. The Durable Object stores 2 MB at most. */
  boardBytes: 1_000_000,
  /** How long a board is kept after its last change */
  keptForMs: 30 * 24 * 60 * 60 * 1000,

  /** What one person draws at once, for example by pasting */
  bytesAtOnce: 1_000_000,
  /** How much one person draws in a second, which slows down whoever draws more */
  bytesPerSecond: 1_000_000,
  /** The shortest time between two changes of one person */
  drawEveryMs: 10,

  pointsPerLine: 5000,
  textLength: 5000,
  /** The length of a person's name */
  name: 24,
  /** How many selected shapes others see. A person's presence holds 4 KB at most. */
  selection: 100,
}

/** A name isn't empty, and has no control characters nor ones that turn the text around. */
export const NAME_PATTERN = '\\s*[^\\s\\p{Cc}\\p{Cf}][^\\p{Cc}\\p{Cf}]*'
