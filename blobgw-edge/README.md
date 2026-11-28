# blobgw-edge — Capability gateway

Authorizes external object access with Ed25519 capability tokens and applies tenant routing, quotas, revocation, and policy checks.

Go module: `github.com/scitrera/memorylayer-storage/blobgw-edge`.
Initial version: **0.7.1**, licensed under [AGPL-3.0-only](LICENSE).

Run `go run ./cmd/blobgw-edge -help`. Use `-policy=postgres` (with
`-database-url`) for deployments that require durable revocation and quotas.

## Signing key

The edge both mints and verifies capability tokens with a single Ed25519 key
pair. There is no separate public-key configuration: the verifier trusts only
the public half of the edge's own signing key.

- `-key-seed-hex` takes a 32-byte Ed25519 seed as 64 hex characters. The key id
  (`kid`) stamped into each token is derived from the public key, so a given
  seed always produces the same key and `kid`.
- If `-key-seed-hex` is empty (the default), the edge generates an ephemeral
  key at startup. Every restart then invalidates all outstanding capabilities,
  and replicas cannot verify each other's tokens.

Production deployments must set a stable seed, sourced from a secret, and every
replica behind the same `-audience` must use the same seed. Only one key is
active at a time, so changing the seed invalidates all capabilities minted
under the old key.

From the repository root:

```sh
cd blobgw-edge
go test ./...
go build ./...
```

The root `go.work` resolves sibling modules for development. Published module
versions use `blobgw-edge/vX.Y.Z` tags. See [development and releases](../docs/releases.md)
and [operations](../docs/operations.md).

### Multipart staging

Clients that support part plans can POST `{"size":130128282,"part_size":16777216}`
to the existing capability-authorized `/staged/{ref}` route. The exact size must
fit the capability and deployment limits; part size must be 5–32 MiB. The response
contains ordered `parts` with `number`, `offset`, `size`, signed `url`, and optional
`headers`. Upload each exact slice with PUT, then use the existing finalize route.
The S3 part signatures bind content lengths. Finalization verifies the complete
consecutive part list and exact sizes before assembly, then performs the ordinary
hashing and CAS commit. Browser-provided completion manifests are not accepted.

Pending multipart identity is persisted in the additive `blob_ref.multipart`
column. Restarts and repeated finalize calls preserve recovery; failed cleanup
retains the row for retry. Both blobgw and blobgw-edge must be upgraded before
turning on multipart clients so either process can abort stale uploads. Roll back
clients first, and drain/abort pending multipart uploads before rolling storage
back. Keep a staging-bucket abort-incomplete-multipart lifecycle rule as a final
backstop for crashes between S3 initiation and database persistence.

No new public routes are required. Proxy each part through the same authenticated
upload route, preserving the signed escaped path/query and Content-Length. Part
URLs expire no later than their minting capability. Existing empty-body staging
requests continue to produce one signed PUT.
