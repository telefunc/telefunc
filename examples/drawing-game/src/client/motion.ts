export { SPRING, loadMotion }

/** How things move here: quick, with a little bounce. */
const SPRING = { type: 'spring', stiffness: 420, damping: 24 } as const

/** What Motion needs for more than the first paint. */
const loadMotion = () => import('./motionFeatures').then(({ domMax }) => domMax)
