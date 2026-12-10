export { useData }

import { useData as useData_ } from '../../shared/react-streaming/index.js'
import { getRawContext } from '../server/context/context.js'
import { provideTelefuncContext } from '../server/context/getContext.js'
import { useTelefuncContext } from './useTelefuncContext.js'

const useData: typeof useData_ = (...args) => {
  const context = useTelefuncContext()
  // Preserve a legacy 1-arg provideTelefuncContext() context, which composeContext() skips.
  if (!context && getRawContext()) return useData_(...args)
  return provideTelefuncContext(context ?? {}, () => useData_(...args))
}
