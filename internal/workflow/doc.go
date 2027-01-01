// Package workflow owns Avenor's durable workflow state machine.
//
// # Contract boundary
//
// Three layers share the contract boundary. The JSON Schema Composition
// Profile v1 (schemas/workflow.profile.json) owns nested template structure
// (valueSchema). It covers node, gate, output, loop, and child-workflow shapes,
// the action discriminator, and additionalProperties rejection at every level.
// The action discriminator is a tagged union that rejects unknown and
// cross-variant fields. The embedded Umpire availability document owns
// top-level presence, required fields, and the schema_version == 1 fairness
// rule.
//
// Typed Go owns the cross-node, graph, and context rules. It also retains
// checks the closed Profile vocabulary cannot express. Those checks cover the
// arbitrary-JSON leaves metadata, branches, outcome_map, and
// input_bindings[*].value. Structural issues in those leaves are suppressed by
// path, so typed Go governs them. Typed Go also enforces duplicate-key
// rejection, the 4 MiB size cap, the 64-level depth cap, and the
// 10,000-members-per-container cap. The generated validator does not cover
// those guarantees.
//
// A template pins a schema version, template ID and version, entry nodes,
// declared nodes, and terminal outcomes. Nodes declare one of the action kinds
// run, loop, team, manual, external, or workflow. Ordinary dependency edges
// are acyclic. Cycles exist only through explicit bounded loops with an
// iteration limit, checkpoint, and exit outcomes. A workflow action pins its
// child template and maps only declared typed inputs, outputs, and outcomes.
//
// Durable commands are authority checked. A command has one idempotency key;
// each emitted event has its own event ID and workflow-scoped sequence. The
// snapshot revision is the last applied workflow sequence. Execution identity
// combines supervisor, workflow, node, activation, and optional attempt/run/
// runtime/session IDs. Completion additionally requires the active lease ID.
// Runtime termination, submitted completion, gate decisions, activation
// acceptance, and workflow completion remain distinct facts.
//
// The stable supervisor hosts the workflow manager. Clients can claim and
// start work explicitly. An enabled in-process controller dispatches eligible
// nodes that opt in and polls configured external gates. Scheduling new
// instances and coordinating campaigns belong to the caller. The store
// serializes updates to each instance's append-only `events.ndjson` log and
// atomically replaces `workflow.json`. Recovery replays durable events beyond
// the snapshot, rebuilds missing snapshots from recoverable logs and expires
// stale leases.
package workflow

//go:generate go run github.com/umpire-tools/umpire-go-gen@v0.2.1 -profile ../../schemas/workflow.profile.json -output-file workflow_schema.gen.go -pkg workflow
