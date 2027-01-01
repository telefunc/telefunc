export { DEFAULT_TOOL }
export type { Tool }

/** `color` and `size` are places in `COLORS` and `SIZES`. */
type Tool = { type: 'pen' | 'bucket'; color: number; size: number }

const DEFAULT_TOOL: Tool = { type: 'pen', color: 0, size: 1 }
