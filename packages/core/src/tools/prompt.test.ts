import { afterAll, afterEach, describe, expect, it, mock } from 'bun:test'
import * as fs from 'node:fs'
import * as os from 'node:os'
import * as path from 'node:path'

const previousHome = process.env.AVENOR_HOME
const home = fs.mkdtempSync(path.join(os.tmpdir(), 'avenor-prompt-test-'))
process.env.AVENOR_HOME = home

const promptMock = mock(async () => {})
const closeMock = mock(() => {})
const listMock = mock(async () => [] as Array<Record<string, unknown>>)
const client = { prompt: promptMock, close: closeMock, list: listMock } as any

const getSupervisorClientMock = mock(async (_supervisorId?: string) => ({
  client,
  isSingleton: false,
  sup: null,
  supervisorId: '/tmp/avenor-prompt-test.sock',
}))

const { createPromptTool } = await import('./prompt.js')
const { registerExternalRun, forgetExternalRuns } = await import('./run-registry.js')
const promptTool = createPromptTool(getSupervisorClientMock)

describe('promptTool', () => {
  afterEach(() => {
    promptMock.mockClear()
    closeMock.mockClear()
    listMock.mockClear()
    listMock.mockImplementation(async () => [])
    getSupervisorClientMock.mockClear()
    getSupervisorClientMock.mockImplementation(async () => ({
      client,
      isSingleton: false,
      sup: null,
      supervisorId: '/tmp/avenor-prompt-test.sock',
    }))
    forgetExternalRuns('/tmp/avenor-prompt-test.sock')
    fs.rmSync(path.join(home, 'runs'), { recursive: true, force: true })
  })

  afterAll(() => {
    if (previousHome === undefined) delete process.env.AVENOR_HOME
    else process.env.AVENOR_HOME = previousHome
    fs.rmSync(home, { recursive: true, force: true })
  })

  it('prompts a run by label with the selected mode', async () => {
    listMock.mockImplementation(async () => [{ runtime_id: 'rt_2', label: 'worker' }])
    const res = await promptTool({
      runId: 'worker',
      prompt: 'change course',
      mode: 'steer',
      supervisorId: '/tmp/avenor-prompt-test.sock',
    })
    expect(promptMock).toHaveBeenCalledWith('rt_2', 'change course', 'steer')
    expect(res).toEqual({ accepted: true, run_id: 'worker', runtime_id: 'rt_2', mode: 'steer' })
    expect(closeMock).toHaveBeenCalledTimes(1)
  })

  it('defaults to follow-up and resolves a registered run id', async () => {
    fs.mkdirSync(path.join(home, 'runs', 'run-abc'), { recursive: true })
    registerExternalRun({
      runId: 'run-abc',
      label: 'worker',
      supervisorId: '/tmp/avenor-prompt-test.sock',
      sentinelPath: '/tmp/does-not-matter/sentinel.done',
      eventLogPath: '/tmp/does-not-matter/events.ndjson',
      runtimeId: 'rt_7',
    })
    const res = await promptTool({
      runId: 'run-abc',
      prompt: 'next step',
      supervisorId: '/tmp/avenor-prompt-test.sock',
    })
    expect(promptMock).toHaveBeenCalledWith('rt_7', 'next step', 'follow-up')
    expect(res.mode).toBe('follow-up')
  })

  it('rejects an empty prompt and an invalid mode before dialing', async () => {
    await expect(promptTool({ runId: 'run-1', prompt: '   ' })).rejects.toThrow('prompt is required')
    await expect(promptTool({
      runId: 'run-1',
      prompt: 'go',
      mode: 'bogus' as any,
    })).rejects.toThrow('invalid prompt mode')
    expect(getSupervisorClientMock).not.toHaveBeenCalled()
  })
})
