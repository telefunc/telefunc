export { ShopDemo }

import React, { useRef } from 'react'
import { TEAMMATE as TEAM, YOU as CUSTOMER, useSync } from './useSync'
import { type DemoProps, usePress, useTeammate, wait } from './useTeammate'
import { Window } from './Window'

const steps = ['Paid', 'Packed', 'Shipped']
const actions = ['Pack', 'Ship']
const STOCK = 8
/** The customer placed this one before the visitor came */
const FIRST_ORDER = 1041
const otherOrders: Order[] = [
  { id: 1040, step: 2 },
  { id: 1039, step: 2 },
]
const VISIBLE_ORDERS = 3

type Order = { id: number; step: number }
type Change = { type: 'buy' } | { type: 'advance'; id: number }

/** A shop and its dashboard read the same orders, and either one can change them */
function ShopDemo({ onEnd }: DemoProps) {
  const ref = useRef<HTMLDivElement>(null)
  const { windows, send, getVisible } = useSync<Change>()
  const teamOrders = getOrders(getVisible(TEAM))
  const { isPressed, press } = usePress()

  const advance = async () => {
    const order = [...teamOrders].reverse().find(({ step }) => step < actions.length)
    if (!order) return 'end'
    await press()
    send(TEAM, { type: 'advance', id: order.id })
    await wait(1800)
  }
  useTeammate(ref, advance, onEnd)

  return (
    <div ref={ref} className="windows">
      <Shop
        ref={windows[CUSTOMER]}
        orders={getOrders(getVisible(CUSTOMER))}
        onBuy={() => send(CUSTOMER, { type: 'buy' })}
      />
      <Dashboard
        ref={windows[TEAM]}
        orders={teamOrders}
        isPressed={isPressed}
        onAdvance={(id) => send(TEAM, { type: 'advance', id })}
      />
    </div>
  )
}

/** The customer's orders, newest first */
function getOrders(changes: Change[]) {
  const orders: Order[] = [{ id: FIRST_ORDER, step: 0 }]
  for (const change of changes) {
    if (change.type === 'buy') orders.unshift({ id: FIRST_ORDER + orders.length, step: 0 })
    if (change.type === 'advance') advanceOrder(orders, change.id)
  }
  return orders
}

function advanceOrder(orders: Order[], id: number) {
  const index = orders.findIndex((order) => order.id === id)
  const { step } = orders[index]
  orders[index] = { id, step: Math.min(step + 1, steps.length - 1) }
}

type ShopProps = { orders: Order[]; onBuy: () => void }

const Shop = React.forwardRef<HTMLDivElement, ShopProps>(function Shop({ orders, onBuy }, ref) {
  const stock = STOCK - (orders.length - 1)
  const [{ id, step }] = orders
  return (
    <Window ref={ref} name="Your shop">
      <div className="window-body shop">
        <div className="shop-product">
          <Lamp />
          <p>
            <strong>Desk lamp</strong>
            €49 · {stock} left
          </p>
          <button
            type="button"
            className="demo-button"
            aria-disabled={stock === 0}
            onClick={() => {
              if (stock > 0) onBuy()
            }}
          >
            Buy
          </button>
        </div>
        <div key={id} className="shop-order">
          <p>
            Order #{id} <span aria-live="polite">{steps[step]}</span>
          </p>
          <ol style={{ '--progress': step / (steps.length - 1) } as React.CSSProperties}>
            {steps.map((name, i) => (
              <li key={name} data-reached={i <= step}>
                {name}
              </li>
            ))}
          </ol>
        </div>
      </div>
    </Window>
  )
})

type DashboardProps = { orders: Order[]; isPressed: boolean; onAdvance: (id: number) => void }

const Dashboard = React.forwardRef<HTMLDivElement, DashboardProps>(function Dashboard(props, ref) {
  const { orders, isPressed, onAdvance } = props
  const next = [...orders].reverse().find(({ step }) => step < actions.length)
  return (
    <Window ref={ref} name="Your dashboard">
      <div className="window-body dashboard">
        <p className="dashboard-title">
          Orders today <strong key={orders.length}>{orders.length + otherOrders.length + 34}</strong>
        </p>
        <ul>
          {[...orders, ...otherOrders].slice(0, VISIBLE_ORDERS).map(({ id, step }) => (
            <li key={id} data-new={id > FIRST_ORDER}>
              <span className="dashboard-order">
                <strong>#{id}</strong> Desk lamp
              </span>
              <span key={step} className="dashboard-step" data-step={steps[step]}>
                {steps[step]}
              </span>
              {actions[step] && id >= FIRST_ORDER && (
                <button
                  type="button"
                  className="demo-button"
                  data-pressed={isPressed && next?.id === id}
                  onClick={() => onAdvance(id)}
                >
                  {actions[step]}
                </button>
              )}
            </li>
          ))}
        </ul>
      </div>
    </Window>
  )
})

function Lamp() {
  return (
    <svg className="shop-lamp" viewBox="0 0 64 64" aria-hidden="true">
      <path className="shop-light" d="M23 27 6 58h42z" />
      <path className="shop-arm" d="M28 23 46 38 38 56M29 56h18" />
      <path className="shop-shade" d="m14 22 16-13 9 12-20 12z" />
    </svg>
  )
}
