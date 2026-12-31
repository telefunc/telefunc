export { TodoFolder, AngularOnly }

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

function AngularOnly({ children }: { children: ReactNode }) {
  return useFramework() === 'Angular' && children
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
