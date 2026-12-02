import { describe, it, expect } from 'bun:test'
import { defaultControlTools, defaultCoreTools } from './tool-defaults.js'

describe('tool defaults', () => {
  it('shares one wrapper per core control call across both seams', () => {
    // ControlTools' methods return Promise<unknown>; compare through
    // CoreTools' function shape so the reference equality — one wrapper per
    // core call — is the assertion.
    const control = defaultControlTools as {
      result: typeof defaultCoreTools.result
      kill: typeof defaultCoreTools.kill
    }
    expect(defaultCoreTools.result).toBe(control.result)
    expect(defaultCoreTools.kill).toBe(control.kill)
  })
})
