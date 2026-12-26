export { OrdersDemo }

import React, { useRef } from 'react'
import { TEAMMATE, YOU, useSync } from './useSync'
import { useTeammate, wait } from './useTeammate'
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

function OrdersDemo() {
  const ref = useRef<HTMLDivElement>(null)
  const { windows, send, getVisible } = useSync<'order'>()
  useTeammate(ref, async () => {
    send(TEAMMATE, 'order')
    await wait(2200)
  })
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
        onOrder={() => send(TEAMMATE, 'order')}
      />
    </div>
  )
}

type Props = { name: string; newOrders: number; onOrder: () => void }

const OrdersWindow = React.forwardRef<HTMLDivElement, Props>(function OrdersWindow(props, ref) {
  const { name, newOrders, onOrder } = props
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
          <button type="button" className="demo-button" onClick={onOrder}>
            Place an order
          </button>
        </div>
        <div className="orders-bars" aria-hidden="true">
          {bars.map(({ hour, height }) => (
            <div key={hour}>
              <span style={{ '--height': height } as React.CSSProperties} />
              {hour}
            </div>
          ))}
        </div>
      </div>
    </Window>
  )
})
