export { useData }

import { useData as useData_ } from '../../shared/react-streaming/index.js'
import { provideTelefuncContext } from '../server/context/getContext.js'
import { useTelefuncContext } from './useTelefuncContext.js'

const useData: typeof useData_ = (...args) => {
  const context = useTelefuncContext()
  return provideTelefuncContext(context ?? {}, () => useData_(...args))
}
