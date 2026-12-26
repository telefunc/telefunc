export { artistOf, nameOf, hasSecret, knownWord, whatHappens, placeOf, whoWon }

import { COMPUTER, type GameState, type Player } from '../shared'
import type { View } from './GameClient'

function artistOf(state: GameState): Player | undefined {
  return state.players.find(({ id }) => id === state.artist)
}

/** Their name within a sentence. */
function nameOf(player: Player | undefined): string {
  if (player?.id === COMPUTER) return 'the computer'
  return player?.name ?? 'the artist'
}

/** Whether this player drew or guessed the word of this turn. */
function hasSecret({ word, secretTurn }: View, state: GameState): boolean {
  return word !== '' && secretTurn === state.turn
}

/** The whole word for who may know it, else what the server gave away of it. */
function knownWord(view: View, state: GameState): string {
  if (state.phase === 'choosing' || state.phase === 'paused' || state.phase === 'podium') return ''
  if (hasSecret(view, state)) return view.word
  // The word is about to arrive.
  if (state.phase === 'drawing' && state.artist === view.playerId) return ''
  return state.hint
}

function whatHappens(view: View, state: GameState): string {
  const name = nameOf(artistOf(state))
  const isMine = state.artist === view.playerId
  const me = state.players.find(({ id }) => id === view.playerId)
  if (state.phase === 'paused') return 'The game waits for you'
  if (state.phase === 'podium') return 'Final scores'
  if (state.phase === 'reveal') return 'The word was'
  if (state.phase === 'choosing' && isMine) return 'Your turn to draw'
  if (state.phase === 'choosing') return `${name} is choosing a word`
  if (isMine) return 'Draw this'
  if (me && me.gain > 0) return 'The word is'
  return `What is ${name} drawing?`
}

/** Those with the same score share a place. */
function placeOf(player: Player, ranking: Player[]): number {
  return ranking.findIndex(({ score }) => score === player.score) + 1
}

function whoWon(ranking: Player[], playerId: string): string {
  const winners = ranking.filter((player) => placeOf(player, ranking) === 1)
  if (winners.length > 2) return `${winners.length} winners`
  if (winners.length === 2) return `${winners[0].name} and ${winners[1].name} win`
  if (winners[0].id === playerId) return 'You win!'
  return `${winners[0].name} wins`
}
