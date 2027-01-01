# Install Avenor and run one horse

Your coding agent can answer a question itself even when you meant to send it to another agent. Ask it to use Avenor and show you the run ID. That gives you a way to check who answered.

## Install the CLI

Pick one command. On macOS or Linux you can use mise or the installer. [Read the script](https://avenor.douggo.com/install.sh) before piping it to `sh`. You can also download a binary, `.deb` or `.rpm` from [GitHub Releases](https://github.com/sdougbrown/avenor/releases/latest).

<!--@include: ./.vitepress/partials/install.md-->

Check that the shell you use to start your agent can find Avenor:

```bash
avenor --version
```

Look for a version number. You still need a working [backend](backends.md) and access to a model. Pick one you can already use on this machine. For example, if you can start Pi and get an answer, use `pi`.

## Connect your host

Install the plugin for the agent that will send the work out. It runs `avenor mcp` and supplies the skills for [dispatch](../marketplace/plugins/avenor/skills/avenor-orchestrate/SKILL.md), [peer groups](../marketplace/plugins/avenor/skills/avenor-groups/SKILL.md) and [workflows](../marketplace/plugins/avenor/skills/avenor-workflow/SKILL.md).

<!--@include: ./.vitepress/partials/plugin.md-->

For Antigravity, follow the [plugin and sidecar setup](agy-plugin.md#setup). Other clients can [start the MCP server directly](mcp.md#stdio).

Open a **new session or Codex task** in an empty directory. Ask the host to list its Avenor tools. Look for `spawn` and `result`.

## Send a read-only request

Give your host this instruction. Replace `pi` with the backend you checked. The horse needs no files or tools. The prompt asks it to leave the directory alone. Use [isolation](trust.md) if you need to enforce that.

```text
Use Avenor's spawn tool once with backend pi, this directory as dir,
park set to false and this prompt:
"Reply with the single word OK and nothing else. Use no tools."
Show me the run_id. Call result with that run_id and a timeout of 90s.
Show me the status and output. Stop if anything needs permission.
```

## Check the result

Compare the `run_id` from [spawn](mcp.md#spawn) with the one your host passed to [result](mcp.md#result). Look for `ready: true` and `OK` in `output`. If `ready` is false, ask for `result` again with the same ID. A timeout on that call leaves the run alone.

If you see `pending_permission`, inspect the request. Cancel this run with `cancel` and its run ID rather than approving tool use for a one-word answer.

## Troubleshooting

- **No Avenor tools:** Check the plugin in [Claude Code](claude-plugin.md#verification) or [Codex](codex-plugin.md#verification). Check `PATH` in the host environment and start a fresh session.
- **Backend missing or login failed:** Start the backend directly on the same machine. Check its [prerequisites](backends.md) and sign in before you try again. Avenor uses `opencode-acp` by default if you omit the backend.

Once you have an answer, [choose a run type](choose.md) for the work you actually wanted done.
