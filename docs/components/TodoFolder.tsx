export { TodoFolder, OnlyIn, NotIn }

import React, { type ReactNode, useSyncExternalStore } from 'react'

const folders: Record<string, string> = {
  Vike: 'pages/index',
  Nuxt: 'app',
  'Next.js': 'app',
  'React Router': 'app',
  Angular: 'src/app',
  Analog: 'src/app',
}

type Props = { path?: string; file?: string; children?: ReactNode }

function TodoFolder({ path, file, children }: Props) {
  const folder = folders[useFramework()] ?? 'src'
  if (file) return <code>{`${folder}/${file}`}</code>
  if (path === undefined) return <code>{folder}</code>
  if (path === folder) return children
  return null
}

type FrameworkProps = { framework: string; children: ReactNode }

function OnlyIn({ framework, fallbackFor, children }: FrameworkProps & { fallbackFor?: string }) {
  const selected = useFramework()
  return (selected === framework || selected === fallbackFor) && children
}

function NotIn({ framework, children }: FrameworkProps) {
  return useFramework() !== framework && children
}

function useFramework() {
  return useSyncExternalStore(
    subscribe,
    () => localStorage.getItem('docpress:choice:frameworks') ?? 'Vike',
    () => 'Vike',
  )
}

function subscribe(update: () => void) {
  window.addEventListener('storage', update)
  return () => window.removeEventListener('storage', update)
}
