export { useDialog }

import { useLayoutEffect, useRef } from 'react'

function useDialog(onClose: () => void) {
  const dialog = useRef<HTMLDialogElement>(null)
  useLayoutEffect(() => {
    const el = dialog.current
    if (el === null) throw new Error('Missing dialog element.')
    el.showModal()
    // Gives the focus back
    return () => el.close()
  }, [])

  async function dismiss() {
    const el = dialog.current
    if (el === null || el.inert) return
    el.inert = true
    el.classList.add('closing')
    await Promise.allSettled(el.getAnimations().map((animation) => animation.finished))
    onClose()
  }

  return { dialog, dismiss }
}
