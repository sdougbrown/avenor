import type { Rpc } from '@opencode/plugin/rpc'

export type PanelRun = { runId: string; label: string; status: string }
export type PanelTranscript = { kind: string; text: string }[]
export type PanelSnapshot = { runs: PanelRun[]; transcript: PanelTranscript }

export const AvenorPanel = {
  id: 'dougbots.avenor.panel',
  methods: {
    snapshot: {
      input: {
        type: 'object',
        properties: { sessionID: { type: 'string', minLength: 1 }, runId: { type: 'string' } },
        required: ['sessionID'],
        additionalProperties: false,
      },
      output: {
        type: 'object',
        properties: {
          runs: {
            type: 'array',
            items: {
              type: 'object',
              properties: { runId: { type: 'string' }, label: { type: 'string' }, status: { type: 'string' } },
              required: ['runId', 'label', 'status'],
              additionalProperties: false,
            },
          },
          transcript: {
            type: 'array',
            items: {
              type: 'object',
              properties: { kind: { type: 'string' }, text: { type: 'string' } },
              required: ['kind', 'text'],
              additionalProperties: false,
            },
          },
        },
        required: ['runs', 'transcript'],
        additionalProperties: false,
      },
    },
  },
  events: {},
} as const satisfies Rpc.PortableDefinition
