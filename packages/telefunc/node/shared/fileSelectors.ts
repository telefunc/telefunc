export { SCRIPT_FILE_RE, TELEFUNC_FILE_RE, TELEFUNC_SCRIPT_RE, NODE_MODULES_RE }

import { javaScriptFileExtensionList } from '../../utils/isScriptFile.js'

// The modules of the app that webpack and Turbopack give to Telefunc
const SCRIPT_FILE_RE = new RegExp(`\\.(${javaScriptFileExtensionList.join('|')})$`)
const TELEFUNC_FILE_RE = /\.telefunc\./
const TELEFUNC_SCRIPT_RE = new RegExp(`\\.telefunc${SCRIPT_FILE_RE.source}`)
const NODE_MODULES_RE = /node_modules/
