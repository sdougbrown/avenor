# Trust model and control surfaces

Avenor records workflow state, enforces command prerequisites, and gives one process at a time the controller leader lease. It runs agents as your OS user. A worker that shares that user's identity can reach anything that user can reach, including the control socket and the workflow root. This page separates what the code checks from what you arrange around it.

## Controls

The host MCP workflow tool takes nine actions. The Go and TypeScript MCP servers call it `workflow`; the Pi and OpenCode extensions call it `avenor_workflow`. [`schemas/workflow.input.json`](../schemas/workflow.input.json) defines the action union, [`internal/workflowtool/router.go`](../internal/workflowtool/router.go) admits and routes each action, and the TypeScript router applies the same applicability table. The control socket in [`internal/control/server.go`](../internal/control/server.go) exposes the wider workflow method family.

| Job | Where |
| --- | --- |
| Spawn, observe, steer, answer a permission | Host MCP tools (`spawn`, `status`, `result`, `prompt`, `answer_permission`), CLI commands, and socket clients. Backend capabilities differ; see [Backends](backends.md). |
| Read a workflow | Host MCP `workflow` actions `status`, `wait`, `inspect`, `events`, `ready`, and `controller_status`; `avenor workflow` commands; and socket methods `workflow.status`, `workflow.wait`, `workflow.inspect`, `workflow.events`, `workflow.ready`, `workflow.controller.status`, and `workflow.controller.list`. `ready` reports candidates and grants no lease. |
| Complete work or decide a gate | MCP actions `complete` and `gate`, matching CLI commands, or `workflow.command`. |
| Cancel an instance | MCP `cancel`, CLI `cancel`, or `workflow.cancel`. The supervisor records actor and reason, then cancels the instance's runtimes it still owns. |
| Skip or unblock | CLI `skip` and `unblock`, or `workflow.command`. |
| Claim, start or renew a lease manually | Socket `workflow.command` operations `claim`, `start` and `heartbeat`. |
| Register templates, instantiate workflows, manage controllers | `avenor workflow create` and `instantiate`; `avenor workflow controller create`, `enable`, and `disable`; and socket methods `workflow.create`, `workflow.instantiate`, `workflow.controller.create`, `workflow.controller.enable`, and `workflow.controller.disable`. The MCP tool exposes no action for these jobs. Startup also reconciles host-owned controller definition files from `--workflow-controller-dir`; see [Workflow Controllers](stable.md#workflow-controllers). |
| Dispatch automatically | Only the in-process controller leader. There is no public `workflow.dispatch`. |

A new `complete` must match the attempt, activation, active lease ID and owner-token digest. A duplicate completion for the same attempt returns as an idempotent no-op. Registering different template content under an existing ID and version causes a conflict.

Removing a tool from a child surface does not confine the process. A same-user worker with a shell can still dial the control socket directly. A different socket path changes which file the worker needs to reach.

## Avenor checks vs you arrange

### Who can reach the supervisor?

A worker running as the supervisor's user opens the `0600` socket and calls `workflow.cancel` or `workflow.controller.enable`, then reads any provider key left in the inherited environment.

**Avenor checks.** On Unix, Avenor creates the control socket with mode `0600`. It binds owner-gated run methods such as `spawn`, `prompt`, `cancel`, and `answer_permission` to an owner capability; the `workflow.*` and `workflow.controller.*` methods do not call `ensureOwner`. It writes new workflow and controller state as `0700` directories and `0600` files, and refuses dispatch when a controller loses its leader lease. Before launching a child, it removes inherited Avenor identity and peer credentials. The launch can supply fresh credentials for that child. Other environment variables can pass through, including provider keys.

**You arrange.** Run a dedicated `avenor stable` for each automation with its own `--control-socket`, `--workflow-root`, `--workflow-adapter-dir` and `--workflow-controller-dir`. Strip unrelated credentials from the supervisor environment. Use OS identities and filesystem permissions to deny workers access to the socket, store and publisher credentials. Test those restrictions from the worker's actual environment.

### Who can speak as the operator?

A worker tells another agent that the operator approved a deploy.

**Avenor checks.** A message from run ID `operator` came from a client that holds the operator token. The broker stamps the sender, and refuses that ID from every other run, registration and linked branch. It also refuses copies that differ only in case, spacing or punctuation. It does not detect lookalike letters from other scripts. An operator message grants nothing by itself: permission requests and workflow gates keep their own credentials.

**You arrange.** Keep the operator token from workers. A worker that runs as your OS user with a shell can read a broker profile on that machine, and can then send as you. Store the profile only on the machines that need it. Run workers you don't trust with it under a separate OS identity or in a sandbox.

### Where does a worker run?

A reviewer started in the untrusted checkout picks up that repository's instruction files. A worker with write access edits the checkout.

**Avenor checks.** If the template declares a working directory, Avenor requires a clean absolute path and checks that the directory exists before starting the runtime. Otherwise, the worker starts in the supervisor's working directory. A `command` completion contract runs its declared executable directly in that directory with an empty environment, a deadline and bounded output. Avenor sets the directory and never creates worktrees or attempt directories; it does not filter the directory's contents or bound writes.

**You arrange.** Prepare the working directory before dispatch. Run attempts outside the untrusted PR checkout on prepared inputs in a separate work directory. Keep repository instructions from configuring the reviewer. Confine worker writes with filesystem policy or a trusted wrapper. Put publication and notifications in a separately credentialed runner.

### Which report can you publish?

A worker writes `LGTM` to its report and stages it. The digest matches the stored copy while the review never happened.

**Avenor checks.** Before recording completion, Avenor copies each submitted artifact into a fresh evidence directory. It hashes the stored copy, checks any supplied SHA-256, and records the path, size and digest. Copy or digest failures prevent completion.

**You arrange.** Require a completion contract that names the report you will read. For each artifact, open the stored copy under the workflow root and match its SHA-256 to the evidence entry from `inspect` before using it. Treat the content as untrusted output from the worker, and never publish from a worker-writable path. Keep workers from writing to the workflow root so they cannot change the evidence afterward.

### Who approved this revision?

Any socket client submits `workflow.command` with the `gate` op, operation `satisfy`, actor `doug`, a reason, evidence IDs and the pinned subject. The gate records `doug` with no proof that Doug answered.

**Avenor checks.** Each new decision on a bound gate must match the activation's pinned type, repository, pull request and revision. An unresolved pin blocks the decision. A changed PR head leaves the existing gate intact.

Human decisions require an actor, reason and at least one evidence ID. An `external_result` requires a poll ID, source, observation time, subject, result, response hash and evidence. On unbound gates, external results and human decisions with a declared `subject_type` require a nonempty subject type. Avenor does not compare it with the declaration or authenticate the actor. Gate instances belong to one activation, and nothing observes a repository head to create another activation. The controller parks only auto external nodes, which validation forbids from carrying human or machine gates, and submits only `external_result` decisions for parked external gates.

**You arrange.** Have the runner start a new instance for the new revision and recheck the head before publication. Authenticate the person at the bridge, record actor and reason, and hold on a stale or ambiguous reply. On an unbound `subject_type` gate, compare the subject type in the bridge.

### Which adapters can you trust?

An unchanged, owner-only adapter executable that checks nothing returns `passed` for the pinned subject. File identity checks pass and the gate follows its outcome.

**Avenor checks.** A version 1 manifest names the adapter, its absolute executable path, arguments, timeout and stdout/stderr limits. `inherit_env` lists the environment variables it may receive. On Unix, Avenor checks path ownership and write permissions at load and before execution. It refuses a changed manifest or executable identity. The adapter must return one complete JSON object on stdout. A directory-level registry load failure leaves every adapter unavailable and parks external gates while workflow RPCs and controller dispatch continue. A bad manifest skips only that adapter.

**You arrange.** Install manifests in a private owner-only directory and point `executable` at your own non-writable binaries. Use `inherit_env` only for variables the adapter needs. Keep credentials out of workflow data and manifest files. Vet adapter code because a trusted adapter can return a wrong `passed` for the exact subject. Treat a registry load error as a broken deployment: fix the manifest or directory and reload the supervisor.

For the full workflow resource, gate rules, and recovery behavior, see [Durable Workflows](workflow.md) and the [Workflow Controller Example](workflow-controller.md). The remote human bridge contract is in [Human gate escalation](escalation.md).
