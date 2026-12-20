import { executeGroup, type GroupProvider } from '../group.js'

export function groupTool(input: unknown, provider: Partial<GroupProvider>) {
  return executeGroup(provider, input)
}
