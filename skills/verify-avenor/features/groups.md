# Peer groups

Run from the repository root:

```sh
go build -o .cache/avenor ./cmd/avenor
AVENOR_BINARY=$(pwd)/.cache/avenor go test -race -count=1 ./cmd/avenor -run TestGroupHubRestart -v
```

`cmd/avenor/group_e2e_test.go` starts `avenor broker run` with a temporary profile and connects a branch broker. It drives `avenor group` as two native sessions.

## Proof state

- The hub peer receives a notice, reads the advertised post and joins as `web`.
- A stale pin returns HTTP 409 and a framed conflict. The merged retry sets version 3.
- The branch-only group stays out of the hub list and snapshot. Its roster retains the second route until that route also retires.
- After SIGTERM and restart, the observer sees the handoff, merged pin and the same native membership.
