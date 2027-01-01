export { Checks }

import React, { type ReactNode } from 'react'
import './Checks.css'

/** A list of what you get, with a check mark on each line */
function Checks({ children }: { children: ReactNode }) {
  return <div className="checks">{children}</div>
}
