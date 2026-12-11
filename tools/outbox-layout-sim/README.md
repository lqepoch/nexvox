# Synthetic outbox layout transition checks

Run `go test -race -count=10 ./tools/outbox-layout-sim`. This is a Go test,
not a command or a migration implementation. It has no AWS SDK, credentials,
network, storage, deployment, or default configuration changes.

The fixture covers a known finite manifest with pending, leased, just-expired,
published, exhausted and reconciled prior-writer records. It checks that
quiescence, role fencing, writer-outcome reconciliation and lease expiry are
preconditions. For each manifest position it exercises both a refused
pre-commit move and an applied move whose response is lost. Only a matching
tombstone and destination reconcile. Checks compare exact snapshots, prohibit
activating both copies, and fence acknowledgment using the old epoch. The
inverse move preserves current generation, due time and status, including an
entry created only in V2. Incomplete manifests cannot reopen either direction.

Atomic two-row operations, ownership epoch changes and complete known-key
inventory are assumptions represented by the in-memory model, not proven
properties of real deployment. No simulation of DynamoDB request semantics,
concurrent or distributed execution, writer permissions, epoch issuance, clock
skew, recovery of lost discovery hints, restore of actual data, or delivery
exactly-once. No live migration or rollback is authorized by this test.
