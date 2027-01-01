import type { StatusResult } from './types.js'
import { asRecord, stringField } from './value-fields.js'

function normalizePermission(raw: Record<string, unknown> | null | undefined): StatusResult['pending_permission'] | undefined {
  if (!raw) return undefined
  const request_id = stringField(raw, 'request_id', 'requestID', 'requestId') ?? ''
  const description =
    stringField(raw, 'description', 'question', 'tool', 'title') ?? ''
  const optionsRaw = raw.options
  const options = Array.isArray(optionsRaw)
    ? optionsRaw
        .map((item) => {
          const record = asRecord(item)
          if (!record) return null
          return {
            option_id: stringField(record, 'option_id', 'optionId') ?? '',
            label: stringField(record, 'label', 'name') ?? '',
            kind: stringField(record, 'kind') ?? '',
            ...((record.requires_message === true || record.requiresMessage === true) && { requires_message: true }),
          }
        })
        .filter((item): item is NonNullable<typeof item> => item !== null)
    : []

  if (!request_id && !description && options.length === 0) {
    return undefined
  }

  return { request_id, description, options }
}

export function extractPendingPermission(liveStatus: Record<string, unknown> | null): StatusResult['pending_permission'] | undefined {
  if (!liveStatus) return undefined

  const permission = normalizePermission(asRecord(liveStatus.permission))
  if (permission) return permission

  const pendingPermission = liveStatus.pending_permission
  if (typeof pendingPermission === 'boolean') {
    return undefined
  }

  return normalizePermission(asRecord(pendingPermission))
}
