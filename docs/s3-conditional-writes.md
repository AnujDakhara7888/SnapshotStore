# AWS S3 adapter and checks

SnapshotStore relies on atomic conditional writes to publish table versions.
This check exercises that primitive using two independently constructed AWS S3
clients from the pinned `object_store` 0.14.2 dependency. The example explicitly
selects `S3ConditionalPut::ETagMatch`, which is also the default in that version.
Create uses `If-None-Match: *` and replace uses `If-Match` with the opaque ETag
returned by the latest object read.
[Client source](https://docs.rs/object_store/0.14.2/src/object_store/aws/mod.rs.html)
· [AWS S3 conditional-write behavior](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)

Use an existing AWS S3 general-purpose bucket and a disposable prefix that you
are authorized to write to. Allow `s3:GetObject` and `s3:PutObject` only for the
test prefix. Provide `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_REGION`
(or `AWS_DEFAULT_REGION`) through your environment. Include `AWS_SESSION_TOKEN`
when using temporary credentials.

```sh
./scripts/test-snapshot-s3 --prefix "$SNAPSHOTSTORE_TEST_PREFIX" \
  --report artifacts/s3-conditional-writes.json
```

The runner accepts the same prefix through `SNAPSHOTSTORE_TEST_PREFIX` when
`--prefix` is omitted. The prefix must include at least one key segment.
Each run writes one small object at a fresh `snapshotstore-cas-<uuid>` suffix,
printed to stderr for cleanup. Use your test prefix's retention policy or
remove that single object through your authorized cleanup process.

The check creates the object, rejects a duplicate create, replaces it with
the current ETag, rejects a stale ETag, and races two replacements against
the same ETag. Exactly one racing write must succeed, and the final read must
return that writer's bytes. On success the runner prints JSON with the checked
source commit, worktree cleanliness, client configuration, and results.
`--report` writes a new file without overwriting an existing report. Missing
access or a failed check returns a nonzero exit status.

## Table smoke test

`snapshotstore::storage::s3::S3Storage` is available with the `s3-check`
feature. Construct it from an `AmazonS3Builder` and a nonempty table prefix,
then pass it to the same table API as the local backend. The adapter uses
ETags as version tokens and turns off transparent client retries, so an
ambiguous write reaches the table layer for reconciliation.

```sh
./scripts/test-snapshot-s3 --table --prefix "$SNAPSHOTSTORE_TEST_PREFIX" \
  --report artifacts/s3-table-smoke.json
```

In addition to object permissions, allow `s3:ListBucket` on the test bucket
with a `StringLike` condition on `s3:prefix` matching
`<test-prefix>/*`. S3 can return HTTP 403 for a missing key when listing
permission is limited. The adapter uses one list request for the exact key
prefix to disambiguate. If the key appears or listing is denied, the read
stays an error. Table publication and history use `HEAD` and manifests.
[S3 GetObject permissions](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html#API_GetObject_RequestSyntax)

The command creates an isolated `snapshotstore-table-<uuid>` child prefix
and reports it for cleanup. It checks empty table creation, latest and pinned
rows, matching replay, changed-content rejection, rebasing two writers from
the same version, and committed history. The test role needs no delete
permission. The fixture objects remain in the child prefix after the run.

The default local backend and CLI work without the S3 feature. CI runs the
S3 checks against a local HTTP fixture. The live table smoke test covers the
listed guarantees on an authorized AWS bucket. Fault injection in the full
30-scenario matrix runs against the local backend.
