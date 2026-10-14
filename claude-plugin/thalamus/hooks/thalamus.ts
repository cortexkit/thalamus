import type { Register } from 'claude-code'
import { register as registerCompactionCut } from './compaction-cut.ts'
import { register as registerSteer } from './steer.ts'

// The plugin's one hooks module: Claude Code loads the module hooks.json names, and this
// one registers both of the plugin's hook sets, the compaction cut and steer delivery.
export const register: Register = (on, options) => {
  registerCompactionCut(on, options)
  registerSteer(on, options)
}
