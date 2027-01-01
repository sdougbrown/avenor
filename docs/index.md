---
layout: page
sidebar: false
---

<script setup>
import HandoffMap from './.vitepress/components/HandoffMap.vue'
import './.vitepress/theme/home.css'
</script>

<main class="avenor-home">
<section class="intro home-width">

# Flexible Agent Coordination

<div>

Avenor lets your coding agent send work to other agents across machines and harnesses. Give it a [workflow](#workflows) and tell it what each stage owes you. If the horse comes back without the review you required, the stage doesn’t pass.

<div class="actions">

[Install Avenor ↓](#install) [Compare run types](#choose)

</div>
</div>
</section>

<HandoffMap>

## How three issues changed hands {#handoff}

I gave a coordinator three [poo issues](https://github.com/sdougbrown/poo/issues/865) and went to bed. It hit a provider limit. A relief session joined the [group](groups.md), read the campaign files and took over. It handled 117 of the 136 runs.

The coordinator came back to a rather full inbox. It checked the files and agreed to leave the writing to the relief session. Each supervisor kept its own runs. The coordinator became my liaison so I could answer questions from my phone.

</HandoffMap>

<div class="home-width">
<section class="home-section split">

## What a workflow checks {#workflows}

<div>

An agent can skip a review and tell you it went well. Declare the report as [required evidence](workflow.md#evidence) in a workflow template. Avenor keeps a copy and checks that the report exists. You still have to decide whether it’s any good.

An enabled [workflow controller](workflow-controller.md) dispatches ready stages that opt in. It can’t approve a human gate. A replacement supervisor can pick up progress from the same store. The [trust model](trust.md) covers who can change that state.

</div>
</section>
<section class="home-section">

## Which run type do you need? {#choose}

<!--@include: ./.vitepress/partials/chooser.md-->

[Compare run types and try a team](choose.md)

</section>
<section class="home-section split">
<div>

## Install Avenor {#install}

The CLI is mostly for your agent. You can give it this instruction:

<div class="vp-doc">

```text
Read https://avenor.douggo.com/start.html and check my host and installed backends. Show me the install commands before changing anything. After I approve, run the read-only example and report the result.
```

</div>

[Run your first horse](start.md)

</div>
<div class="setup vp-doc">

### Install the CLI

On macOS or Linux, use mise or [read the script](https://avenor.douggo.com/install.sh) before running it. You can also [download a binary](https://github.com/sdougbrown/avenor/releases/latest).

<!--@include: ./.vitepress/partials/install.md-->

### Add the plugin

Start a new session or task to load the MCP server and skills, including `avenor-workflow`.

<!--@include: ./.vitepress/partials/plugin.md-->

<div class="home-links">

[Claude Code](claude-plugin.md) [Codex](codex-plugin.md) [Antigravity](agy-plugin.md) [Other MCP clients](mcp.md#stdio)

</div>

</div>
</section>
<footer class="home-links" id="join-a-hub">

[CLI reference](cli.md) [Backends](backends.md) [Join a hub](messaging.md#enrolling-a-node)

</footer>
</div>
</main>
