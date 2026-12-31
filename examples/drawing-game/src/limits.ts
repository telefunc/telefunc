/** What one visitor, one game and one address may do: this demo is open to everyone.
 *  How often an address may join is in `cloudflare.config.ts`. */
export const LIMITS = {
  /** People in one game. */
  players: 12,
  /** Pages that play at the same time from one address: a class or an office. */
  seatsPerAddress: 40,
  name: 24,
  guess: 40,
  requestsPerSecond: 5,
  penMovesPerSecond: 60,
  marksPerSecond: 40,
  valuesPerMark: 800,
  valuesPerDrawing: 20_000,
  fillsPerDrawing: 30,
  /** What a game keeps: the last guesses of a turn, and the last drawings for the end. */
  lines: 60,
  pictures: 12,
}
