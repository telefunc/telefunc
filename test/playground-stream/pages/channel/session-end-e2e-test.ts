export { channelPageSessionEnd }

import { expect, autoRetry, getServerUrl } from '@brillout/test-e2e'
import { navigate } from '../../e2e-utils'
import { cardOf } from './upload-refusal-e2e-test'
import { sessionEndedByUnreadable, type SessionEndPage } from '../../../utils'

/** For the lanes on WebSocket: the upload-refusal card's two channels. */
const channelPageSessionEnd: SessionEndPage = {
  title:
    "channel: a session the server ends tells each of its channels its cause by the WebSocket's close, its code and reason as the browser hands them to the page, and the page opens no other WebSocket",
  async open(own) {
    await navigate(`${getServerUrl()}/channel`, undefined, own)
    await own.click('#wire-upload-refused-open')
    await autoRetry(async () => {
      expect((await cardOf(own))?.kept.close).toBe('open')
    })
  },
  async ended(own) {
    const card = await cardOf(own)
    expect([card?.refused.close, card?.kept.close]).deep.equal([sessionEndedByUnreadable, sessionEndedByUnreadable])
  },
}
