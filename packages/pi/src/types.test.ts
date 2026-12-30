import { expect, it } from 'bun:test'
import { normalizePendingPermission } from './types.js'

it('flattens Go permission records and status aliases', () => {
  for (const permission of [
    { request_id: 'r', question: 'Allow?', options: [{ option_id: 'a', name: 'Yes', requires_message: true }] },
    { requestId: 'r', title: 'Allow?', options: [{ optionId: 'a', label: 'Yes', requiresMessage: true }] },
    { requestID: 'r', tool: 'Allow?', options: [{ optionId: 'a', label: 'Yes', requiresMessage: true }] },
  ]) {
    expect(normalizePendingPermission({ pending_permission: true, permission })).toEqual({
      request_id: 'r', description: 'Allow?',
      options: [{ option_id: 'a', label: 'Yes', kind: '', requires_message: true }],
    })
  }
})
