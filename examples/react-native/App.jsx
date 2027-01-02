import { useEffect, useState } from 'react'
import { View, Text } from 'react-native'
import { createClient } from 'telefunc/client'

const api = createClient({ url: 'http://localhost:3000/_telefunc' })

export default function App() {
  const [message, setMessage] = useState('Loading...')

  useEffect(() => {
    async function greet() {
      try {
        const result = await api.hello({ name: 'Eva' })
        setMessage(result.message)
      } catch (error) {
        setMessage(error.message)
      }
    }
    void greet()
  }, [])

  return (
    <View style={{ flex: 1, justifyContent: 'center' }}>
      <Text>{message}</Text>
    </View>
  )
}
