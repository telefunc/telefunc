export { PollDemo }

import React, { useId, useRef } from 'react'
import { TEAMMATE as OTHERS, YOU, useSync } from './useSync'
import { type DemoProps, useTeammate, wait } from './useTeammate'
import { Window } from './Window'

const question = 'Where do we eat on Friday?'
const places = [
  { name: 'The noodle bar', votes: 6 },
  { name: 'Tacos', votes: 5 },
  { name: 'Pizza', votes: 3 },
  { name: 'Same as last week', votes: 2 },
]
/** What the others vote for, one after the other */
const script = [1, 1, 2, 1, 0]

type Vote = { person: number; place: number }

/** Everyone votes on their own screen, and one screen shows the result */
function PollDemo({ onEnd }: DemoProps) {
  const ref = useRef<HTMLDivElement>(null)
  const { windows, send, getVisible } = useSync<Vote>()
  const step = useRef(0)
  const voteNext = async () => {
    if (step.current === script.length) {
      await wait(2000)
      return 'end'
    }
    void send(OTHERS, { person: OTHERS, place: script[step.current] })
    step.current++
    await wait(1700)
  }
  useTeammate(ref, voteNext, onEnd)

  const yourVotes = getVisible(YOU)
  return (
    <div ref={ref} className="windows">
      <Ballot
        ref={windows[YOU]}
        choice={getChoice(yourVotes)}
        total={sum(getResults(yourVotes))}
        onVote={(place) => send(YOU, { person: YOU, place })}
      />
      <Results ref={windows[OTHERS]} results={getResults(getVisible(OTHERS))} />
    </div>
  )
}

function getChoice(votes: Vote[]) {
  return votes.findLast(({ person }) => person === YOU)?.place
}

/** The votes for each place. You have one, and can change it. */
function getResults(votes: Vote[]) {
  const choice = getChoice(votes)
  return places.map(({ votes: earlier }, place) => {
    const others = votes.filter((vote) => vote.person === OTHERS && vote.place === place)
    return earlier + others.length + Number(choice === place)
  })
}

function sum(numbers: number[]) {
  return numbers.reduce((total, number) => total + number, 0)
}

type BallotProps = { choice?: number; total: number; onVote: (place: number) => void }

const Ballot = React.forwardRef<HTMLDivElement, BallotProps>(function Ballot({ choice, total, onVote }, ref) {
  const id = useId()
  return (
    <Window ref={ref} name="You">
      <div className="window-body poll">
        <p id={id} className="poll-question">
          {question}
        </p>
        <div className="ballot" role="group" aria-labelledby={id}>
          {places.map(({ name }, place) => (
            <button key={name} type="button" aria-pressed={choice === place} onClick={() => onVote(place)}>
              {name}
            </button>
          ))}
        </div>
        <p className="poll-total">
          <strong key={total}>{total}</strong> votes
        </p>
      </div>
    </Window>
  )
})

const Results = React.forwardRef<HTMLDivElement, { results: number[] }>(function Results({ results }, ref) {
  const most = Math.max(...results)
  const order = places.map((_, place) => place).sort((a, b) => results[b] - results[a])
  return (
    <Window ref={ref} name="Meeting room">
      <div className="window-body poll">
        <p className="poll-question">{question}</p>
        <ul className="results">
          {places.map(({ name }, place) => {
            const votes = results[place]
            const style = { '--rank': order.indexOf(place), '--share': votes / most }
            return (
              <li key={name} style={style as React.CSSProperties} data-first={order[0] === place}>
                <span>{name}</span>
                <strong key={votes}>{votes}</strong>
              </li>
            )
          })}
        </ul>
      </div>
    </Window>
  )
})
