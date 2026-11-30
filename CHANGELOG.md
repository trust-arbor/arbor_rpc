# Changelog

## Unreleased

## 1.0.0-rc.5 — 2026-11-29

- **Behaviour change:** a full frame queue holds the child back instead of
  closing it. When queued and unacknowledged frames reach `:max_queue_frames`
  (1024) or `:max_queue_bytes` (4 MiB), the rest of the current chunk waits and
  its native credit is not returned, so the child blocks on its output pipe
  until a reader or an acknowledgement makes room. A burst larger than the
  queue now arrives complete and in order. Before, it closed the child with
  `:queue_frame_limit` or `:queue_byte_limit`: 2,000 short lines written at
  once did so even for a `window: 1` subscriber that acknowledged each frame
  immediately. `:queue_frame_limit` is no longer returned, and
  `:queue_byte_limit` only for a single frame larger than `:max_queue_bytes`.
  `Subprocess.capture/2` with a small `:max_queue_frames` succeeds instead of
  failing. A consumer that stops reading now stalls the child instead of
  failing it, so rely on your protocol's request timeouts to notice.
- **Behaviour change:** `:max_queue_frames` and `:max_queue_bytes` are hard
  caps only while the child is running. A child that has exited cannot be held
  back, and the helper keeps its pipe only for `:closed_retention`, so its
  remaining output is queued without waiting for readers, up to a fixed,
  non-configurable allowance of 131,072 frames and 1 MiB beyond the limits.
  That is sized for the default 64 KiB pipe plus the 16 KiB chunk in flight,
  even when every byte is an empty line. Output past the allowance (a
  descendant that outlives the child and keeps writing, or an enlarged pipe
  filled with very short lines) is held back again and dropped with
  `{:final_output_unconfirmed, status}` if unread when the retention ends.
- **Behaviour change:** when the child exits or the stream fails, frames
  already queued are kept while a reader keeps taking them.
  `{:drain_timeout, reason}` is reported once the reader has been idle for
  `:closed_retention`, not that long after the close. An explicit `close/1`
  and the owner's death still discard queued frames at once.
- Fix: a late acknowledgement of a write that had already timed out is no
  longer treated as an invalid helper event, which had made the cleanup that
  follows a write timeout report an unconfirmed receipt.
- Performance: concurrent `Subprocess.write/2` callers no longer contend on one
  shared ETS row. Each pending write is its own row, and the pending count and
  bytes are those rows, so a caller killed at any point cannot leak credit. A
  drain that stops at its 32-write or 5 ms bound is continued in the Actor's
  next turn rather than at the 25 ms maintenance tick, and writes still being
  published no longer take up that bound. On one machine, 64 processes writing
  at once went from about 108 ms to about 4 ms per round. A burst no longer
  returns `:backpressure` from compare-and-swap retry exhaustion; callers
  racing for the last credit can still be refused.
- Fix (macOS): a child that exits at the moment cleanup signals it no longer
  leaves an unconfirmed receipt. `kill` returns `EPERM` for a child that is
  exiting but not yet waitable, which the helper took as lost ownership. It
  now keeps the child owned and waits for the exit within the cleanup budget.
- Fix: a child is no longer closed when the guardian's heartbeat meets a busy
  helper Port. While a large write was still draining into the helper, the
  once-a-second heartbeat was refused with `:backpressure`, which the guardian
  treated as a lost helper: the stream closed with
  `{:cleanup_failed, :helper_failure, {:error, :backpressure}}` and the cleanup
  receipt was unconfirmed. Sustained writes of 1 MiB, the default
  `:max_write_bytes`, closed the child within about a second. A refused
  heartbeat is now kept and retried when the write is acknowledged and every
  25 ms. As a precaution, output credit and close commands are retried the
  same way; no failure of those was reproduced. The guardian's limit on
  cleanup now starts when the helper takes the close, not while the close is
  waiting. A helper that refuses commands for 5 seconds, its owner lease, is
  still failed with `:backpressure`.
- **Removed:** the private `Arbor.RPC.Subprocess.Cleanup` module. It was the
  cleanup used before the native helper, signalling a child by numeric PID.
  Since the helper took over its `proof/3`, `run/3` and `after_exit/3` only
  returned `:unsupported_unmanaged_cleanup`, and nothing called them.
- The native helper is compiled with `-fstack-protector-strong` and
  `-D_FORTIFY_SOURCE=2`.
- Tests: seeded protocol fuzzing of the helper under the address and
  undefined-behaviour sanitizers, seeded fuzzing of the packet, frame and
  JSON-RPC parsers, and opt-in order-of-magnitude performance guards
  (`mix test --only performance`). See
  [Development](docs/DEVELOPMENT.md#fuzzing-and-benchmarks).
- Docs: `Arbor.RPC.JSONRPC`, `StdioFraming`, `PortEnvironment` and `LogSummary`
  have module documentation.

## 1.0.0-rc.4 — 2026-10-31

- Refresh the coordinated release candidate for ArborMCP 2.0.0-rc.7 and ArborACP/adapters 1.0.0-rc.5. JSON-RPC, framing, native subprocess behavior and dependencies are unchanged from 1.0.0-rc.3.
- Update installation and source-archive examples for the new owning tag. Stable promotion still requires the remaining qualification and continuous 48-hour soak.

## 1.0.0-rc.3 — 2026-10-26

- `JSONRPC.parse_unvalidated/1` accepts a request or notification that leaves
  out `params`, as JSON-RPC 2.0 allows, with empty params. It used to return
  `{:error, :invalid_message}`, so a peer's `ping` or list-change notification
  sent without params was dropped. A response that also names a method stays a
  response.
- **Behavior change:** `Subprocess.close/1` closes the child's stdin first and
  sends TERM only if the child outlives the new `:eof_grace` option (default
  250 ms), then KILL after `:term_grace`. This follows the MCP stdio shutdown
  order; a child that exits on EOF is never signalled. Closing a child that
  ignores stdin now takes up to `eof_grace` longer. An omitted `:eof_grace`
  shrinks to fit a smaller `:cleanup_timeout`, so existing budgets stay valid;
  `eof_grace: 0` restores the previous immediate TERM. In group mode, an exited
  leader's remaining group is signalled without the EOF grace, and stream
  failures (frame, queue or mailbox pressure, helper protocol errors) skip it
  so readers get the error promptly. KILL is always sent before the cleanup
  budget ends, even after a late wake.
- Add `Subprocess.close_input/1`, which sends stdin EOF after admitted writes
  drain and keeps output readable.
- The C compiler is now optional. Without one, the build warns and continues;
  JSON-RPC and framing work and `Subprocess` returns
  `{:error, :native_helper_unavailable}`. Add `Subprocess.available?/0`. Set
  `ARBOR_RPC_NATIVE` or `config :arbor_rpc, native_helper:` to `required` to
  fail the build instead, or `skip` to never build the helper.
- Build the helper into `_build/<env>/lib/arbor_rpc/priv/native/` instead of
  the dependency's source tree, so environments and `MIX_TARGET`s no longer share
  one binary and a read-only dependency directory works.
- Compiler warnings fail the build only inside this repository, not in
  dependency installs. The rebuild stamp now includes the compiler's `--version`.
  Without a compiler, a helper built from different source or for another
  architecture is removed rather than kept. Generated files that older releases
  left in the source `priv/native/` are removed. A `CC` that contains arguments
  is a build error.
- The helper sleeps until its next deadline or child exit (via SIGCHLD) instead
  of waking every 5 ms; idle CPU fell about ninefold in a 10-second macOS check.
- Native helper protocol version 2 adds the EOF grace to its startup arguments
  and an input EOF command. CI now runs the helper's C-level protocol and
  post-reap suites, and the archive check covers a compiler-free install.

## 1.0.0-rc.2 — 2026-10-22

- **Security:** `Arbor.RPC.Subprocess.Command.resolve/4` ignores relative and empty child `PATH` entries. They previously resolved against the child's working directory, so a bare command name could select an executable planted in an untrusted workspace.
- Refresh published-RC installation guidance and consolidate current documentation.


## 1.0.0-rc.1 — 2026-10-08

- Ship agent usage rules in Hex archives and ExDoc, with downstream UsageRules
  setup guidance and API-reference validation through the existing docs gate.
- Return `{:ok, map} | {:error, reason}` from `Subprocess.stats/1`; add
  `stats!/1` for explicit value-or-raise inspection. Queue fields and ownership
  accounting are unchanged.

- Remove generic actor `call/2,3` from the Subprocess facade. FramedStream and
  write admission use an internal implementation owner, preserving generation,
  deadlines, capacity, acknowledgement and cleanup checks.
- Start independent 1.x versioning for this newly extracted package.
- Preserve the published `2.0.0-rc.1` archive and tag; retire the superseded
  candidate after the replacement is published and its installation verified.
- Update installation, migration and release tooling for independent versions.

## 2.0.0-rc.1 — 2026-10-06

Published initial extraction candidate. Its 2.x version was a coordinated
versioning mistake; this new library now starts its independent 1.x line.
The existing release and tag remain available.

- Provide neutral `Arbor.RPC.*` JSON-RPC, framing, environment isolation and
  subprocess ownership shared by MCP and ACP.
- Build the owned native parent from C17 source on macOS/Linux. Typed cleanup
  receipts distinguish child reaping, targeted-group absence and uncertainty;
  assembled releases include the helper and need no runtime compiler. Windows
  native subprocess operations are unsupported.
- Fix the private write-publication race: after claiming a write, reload its
  published binary and verify the same phase, producer and original deadline.
  Keep existing count/byte limits and uncertain-outcome accounting unchanged.
- Document the dependency split in the [v1 to v2 migration guide](https://github.com/trust-arbor/arbor_mcp/blob/master/docs/guides/MIGRATING_V1_TO_V2.md).
- Extract the RPC project to its own repository with its existing history, root
  `v<version>` source links, independent BEAM CI and source-archive checks.
- Ship public-API quickstart, troubleshooting and development guides alongside
  the native ownership and resource-limit contract.

Stable promotion remains gated on the unfinished 48-hour qualification. Cleanup
does not promise containment of descendants that escape the targeted group.

## 2.0.0-dev

Initial package extraction from ExMCP. Full v2 runtime qualification remains pending.
