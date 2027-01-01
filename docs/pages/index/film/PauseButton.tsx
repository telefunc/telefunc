export { PauseButton }

import React from 'react'

function PauseButton({ isPaused, onClick }: { isPaused: boolean; onClick: () => void }) {
  let action = 'Pause'
  if (isPaused) action = 'Play'
  return (
    <button type="button" className="film-pause" data-paused={isPaused} aria-label={action} onClick={onClick}>
      <i />
    </button>
  )
}
