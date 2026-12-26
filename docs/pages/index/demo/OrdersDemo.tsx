export { OrdersDemo }

import React, { useRef } from 'react'
import { TEAMMATE, YOU, useSync } from './useSync'
import { type DemoProps, usePress, useTeammate, wait } from './useTeammate'
import { Window } from './Window'

const startTotal = 1284
/** Orders per hour. The last hour is still running. */
const hours = [
  { hour: '9', orders: 96 },
  { hour: '10', orders: 141 },
  { hour: '11', orders: 188 },
  { hour: '12', orders: 232 },
  { hour: '13', orders: 214 },
  { hour: '14', orders: 173 },
  { hour: '15', orders: 158 },
  { hour: 'Now', orders: 82 },
]
const MAX_ORDERS = 240
const TEAMMATE_ORDERS = 4

function OrdersDemo({ onEnd }: DemoProps) {
  const ref = useRef<HTMLDivElement>(null)
  const { windows, send, getVisible } = useSync<'order'>()
  const ordered = useRef(0)
  const { isPressed, press } = usePress()
  const order = async () => {
    await press()
    send(TEAMMATE, 'order')
    ordered.current++
    await wait(2000)
    if (ordered.current % TEAMMATE_ORDERS === 0) return 'end'
  }
  useTeammate(ref, order, onEnd)
  return (
    <div ref={ref} className="windows">
      <OrdersWindow
        ref={windows[YOU]}
        name="You"
        newOrders={getVisible(YOU).length}
        onOrder={() => send(YOU, 'order')}
      />
      <OrdersWindow
        ref={windows[TEAMMATE]}
        name="Your teammate"
        newOrders={getVisible(TEAMMATE).length}
        isPressed={isPressed}
        onOrder={() => send(TEAMMATE, 'order')}
      />
    </div>
  )
}

type Props = { name: string; newOrders: number; isPressed?: boolean; onOrder: () => void }

const OrdersWindow = React.forwardRef<HTMLDivElement, Props>(function OrdersWindow(props, ref) {
  const { name, newOrders, isPressed, onOrder } = props
  const bars = hours.map(({ hour, orders }) => {
    if (hour !== 'Now') return { hour, height: orders / MAX_ORDERS }
    return { hour, height: Math.min(1, (orders + newOrders * 4) / MAX_ORDERS) }
  })
  return (
    <Window ref={ref} name={name}>
      <div className="window-body orders">
        <div className="orders-top">
          <p>
            Orders today
            <strong key={newOrders}>{(startTotal + newOrders).toLocaleString('en-US')}</strong>
          </p>
          <button type="button" className="demo-button" data-pressed={isPressed} onClick={onOrder}>
            Place an order
          </button>
        </div>
        <div className="orders-bars" aria-hidden="true">
          {bars.map(({ hour, height }, i) => (
            <div key={hour}>
              <span style={{ '--height': height, '--i': i } as React.CSSProperties} />
              {hour}
            </div>
          ))}
        </div>
      </div>
    </Window>
  )
})
