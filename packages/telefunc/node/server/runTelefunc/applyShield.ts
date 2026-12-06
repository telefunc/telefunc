export { applyShield }

import { getShieldLayers, shieldApply, shieldIsMissing, logShieldError, verifyOuter } from '../shield.js'
import { formatIssues, validateArguments } from '../shield/standardSchema.js'
import { restoreContext, type Context } from '../context/context.js'
import { stringify } from '@brillout/json-serializer/stringify'
import { assertWarning } from '../../../utils/assert.js'
import { isProduction } from '../../../utils/isProduction.js'
import { settledOrAborted } from '../../../utils/settledOrAborted.js'
import type { Telefunction } from '../types.js'
import type { ConfigResolved } from '../serverConfig.js'

type RunContext = {
  telefunction: Telefunction
  telefunctionName: string
  telefuncFilePath: string
  telefunctionArgs: unknown[]
  context: Context
  clientGone: AbortSignal
  serverConfig: Pick<ConfigResolved, 'log'>
}

async function applyShield(
  runContext: RunContext,
): Promise<{ isValidRequest: true; parsedArgs: unknown[] } | { isValidRequest: false }> {
  const { telefunction, telefunctionArgs, telefunctionName, telefuncFilePath } = runContext

  const layers = getShieldLayers(telefunction)
  if (layers) {
    // Each layer validates what the layer around it passed on, as a call from the server does
    let currentArgs = telefunctionArgs
    for (const layer of layers) {
      if (layer.kind === 'types') {
        const applyResult = restoreContext(runContext.context, () => verifyOuter(layer.verifier, currentArgs))
        if (applyResult === true) continue
        logInvalidArguments(runContext, applyResult)
        return { isValidRequest: false }
      }
      // Validators can read getContext(), as the telefunction can
      const validating = restoreContext(runContext.context, () => validateArguments(layer.shieldArgs, currentArgs))
      await settledOrAborted(validating, runContext.clientGone)
      if (runContext.clientGone.aborted) {
        // The client left during validation: the call ends without running the telefunction
        validating.catch(() => {})
        return { isValidRequest: false }
      }
      const validated = await validating
      if (validated.issues !== undefined) {
        logInvalidArguments(runContext, formatIssues(validated.issues))
        return { isValidRequest: false }
      }
      currentArgs = validated.value
    }
    return { isValidRequest: true, parsedArgs: currentArgs }
  }

  const hasShield = !shieldIsMissing(telefunction)
  // No build generates a shield for the `telefunctions` passed to `serve()`: without shield(), they accept no argument.
  if (!hasShield && telefuncFilePath === '' && telefunctionArgs.length > 0) {
    logInvalidArguments(
      runContext,
      `${telefunctionArgs.length} arguments to a telefunction without shield(), see https://telefunc.com/shield`,
    )
    return { isValidRequest: false }
  }
  if (isProduction()) {
    assertWarning(
      hasShield || telefunctionArgs.length === 0,
      `The telefunction ${telefunctionName}() (${telefuncFilePath}) accepts arguments yet is missing shield(), see https://telefunc.com/shield`,
      { onlyOnce: true },
    )
  }
  if (!hasShield) {
    return { isValidRequest: true, parsedArgs: telefunctionArgs }
  }

  const applyResult = restoreContext(runContext.context, () => shieldApply(telefunction, telefunctionArgs))
  if (applyResult === true) {
    return { isValidRequest: true, parsedArgs: telefunctionArgs }
  }
  logInvalidArguments(runContext, applyResult)
  return { isValidRequest: false }
}

function logInvalidArguments(runContext: RunContext, wrongType: string) {
  logShieldError(
    {
      telefunctionName: runContext.telefunctionName,
      telefuncFilePath: runContext.telefuncFilePath,
      subject: 'the arguments passed',
      wrongType,
      extra: `Arguments: \`${serializeArguments(runContext.telefunctionArgs)}\`.`,
    },
    runContext.serverConfig.log.shieldErrors,
  )
}

// The arguments may hold values JSON can't express, such as a `BigInt` or a callback.
function serializeArguments(args: unknown[]): string {
  try {
    return stringify(args, {
      replacer: (_key, value) => (typeof value === 'function' ? { replacement: '[Function]' } : undefined),
    })
  } catch {
    return '[unserializable arguments]'
  }
}
