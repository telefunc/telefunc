// An extension that opens channels as its values are serialized imports this where it's registered: Telefunc has the
// channels code before the extension's first value.
import * as channels from './channels.js'
import { linkChannels } from '../../../client/remoteTelefunctionCall/loadClientCode.js'

linkChannels(channels)
