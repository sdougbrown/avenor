---
layout: home

hero:
  name: 🏇 Avenor
  tagline: Agent orchestration harness — dispatch across runtimes, monitor events, handle permissions.
  actions:
    - theme: brand
      text: CLI Reference
      link: /cli
    - theme: alt
      text: GitHub
      link: https://github.com/sdougbrown/avenor

features:
  - icon: 🐎
    title: Cross-runtime dispatch
    details: Run OpenCode, Claude Code, Codex, Gemini, Cursor, pi, or a poo binary from any top-level agent. Avenor brokers the boundary so your sub-agents can spawn sub-agents.
  - icon: 🪵
    title: Structured event log
    details: Every run writes typed NDJSON events. Tail them live with avenor watch, classify by severity, drive permission responses and downstream triggers.
  - icon: 🥕
    title: Permission brokering
    details: File handler, control socket, or auto-approve. Backends forward tool approval requests; avenor answer writes the response atomically without blocking the run.
  - icon: 🪣
    title: Long-lived supervision
    details: avenor stable manages multiple child runtimes under one socket. Spawn, cancel, tail, and prompt individual runs without restarting the supervisor.
---

## Install

```bash
# Homebrew (macOS)
brew install sdougbrown/tap/avenor

# mise (macOS & Linux)
mise use -g github:sdougbrown/avenor

# Install script (macOS & Linux)
curl -fsSL https://avenor.douggo.com/install.sh | sh
```

Or with Go: `go install github.com/sdougbrown/avenor/cmd/avenor@latest`

Archives, `.deb`, and `.rpm` packages on [GitHub Releases](https://github.com/sdougbrown/avenor/releases/latest).

## Join a hub

Use [peer groups](groups.md) to share a plan and hand off work across nodes.

A hub broker connects top-level sessions on different machines and includes local supervisors in the same peer view.

On the hub host:

```bash
avenor broker init --addr 127.0.0.1:8787 --advertise-url https://hub.example.com
avenor broker run
```

On each additional node, request pairing. On the hub, accept the printed code with `avenor broker accept <CODE>`:

```bash
avenor broker enroll --url https://hub.example.com
```

After enrollment, `avenor stable` and the Pi, OpenCode, Claude Code, Codex, and Antigravity integrations read the node client config automatically. See [Broker profiles](messaging.md#broker-profiles-and-node-client-config) and [Enrolling a node](messaging.md#enrolling-a-node).
