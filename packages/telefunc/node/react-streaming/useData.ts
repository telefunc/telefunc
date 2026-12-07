export { useData }

import { useData as useData_ } from '../../shared/react-streaming/index.js'
import { composeContext, getRawContext, restoreContext, isAsyncMode } from '../server/context/context.js'

import { useTelefuncContext } from './useTelefuncContext.js'

const useData: typeof useData_ = (...args) => {
  if (!isAsyncMode()) {
    const context = useTelefuncContext()
    if (context === null && getRawContext()) return useData_(...args)
    return restoreContext(composeContext(getRawContext(), context), () => useData_(...args))
  }
  return useData_(...args)
}
