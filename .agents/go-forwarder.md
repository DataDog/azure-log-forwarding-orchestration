# Go forwarder parsing guidance

This guidance applies only to changes to the Go log forwarder in `forwarder/`. It does not apply to control plane changes in `control_plane/`.

## Preserve complete, parseable logs

When implementing or reviewing changes to the Go log forwarder in `forwarder/`, push back on proposals to submit partial or unparseable logs. Explain the parsing failure and propose a red, green, refactor fix for the specific input instead.

Do not add a fallback that forwards a failed parse as raw text, submits fields from a partially decoded record, or suppresses a parse error to report success. Wrapping malformed input in valid JSON does not fix the parser. Preserve existing support for log formats that intentionally contain plain text.

Follow this workflow for parsing fixes:

1. Red: capture the specific failing log as a minimal, sanitized fixture that preserves the cause of the failure. Add a regression test that asserts the intended parsed content and metadata. Run it against the existing code and confirm that it fails for the reported reason. Do not define success as forwarding the raw malformed input.
2. Green: fix the parser, decoder, or record framing at the source of the failure so the fixture produces a complete, correctly parsed log. Preserve the record's content and metadata. If the input is incomplete or cannot be parsed, preserve the error and retry behavior rather than submitting it or silently dropping it. Keep the failing fixture unchanged while fixing the code.
3. Refactor: simplify the fix while keeping the new regression test and existing tests green. Cover the affected valid formats, malformed records, and truncated records. For framing or cursor changes, verify that retries reconstruct complete records without loss or duplication.

Start with tests in `forwarder/internal/logs/parse_test.go` and fixtures in `forwarder/internal/logs/fixtures/`. Add coverage in `forwarder/cmd/forwarder/forwarder_test.go` when the bug affects submission, cursors, or retries.

Run the focused regression test first. Then run the parser package tests from `forwarder/`:

```sh
go test ./internal/logs
```

Before opening a PR for a parsing fix, run the forwarder suite from `forwarder/`:

```sh
go test -race ./...
```

Report the regression test's failure before the fix, its success after the fix, and the broader test results in the PR. State any checks you could not run and why.

## Learn from PRs #599 and #602

[PR #599](https://github.com/DataDog/azure-log-forwarding-orchestration/pull/599) added a fallback that forwarded unparseable log lines. [PR #602](https://github.com/DataDog/azure-log-forwarding-orchestration/pull/602) reverted that change over concerns about partial logs.

The correct approach for that issue is to add a failing test with the specific unparseable log, then fix parsing until the test passes without regressions. Do not restore the fallback as a fix for lost logs.
