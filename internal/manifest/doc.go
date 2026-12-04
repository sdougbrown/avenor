// Package manifest renders Avenor's canonical feed and CLI-registry
// manifests. Both the run-scoped manifests a poo child receives and the
// manifests `avenor manifest` prints for a host session come from these
// templates, so the two surfaces describe the same tools.
//
// The Umpire schema (schemas/manifest_attachment.umpire.json) is the single
// file of truth for how a manifest attaches to a supervisor: bind coordinates,
// the broker environment, and whether the entries include the delegation
// commands.
package manifest

//go:generate go run github.com/umpire-tools/umpire-go-gen@v0.1.1 -i ../../schemas/manifest_attachment.umpire.json -output-file manifest_attachment.gen.go -pkg manifest
