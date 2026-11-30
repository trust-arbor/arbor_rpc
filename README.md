# ArborRPC

Versioned installation examples and source links below apply after the matching
Hex release and Git tag are published. During release preparation, use the current
published candidate or a local source checkout.

ArborRPC provides shared JSON-RPC, framing and environment mechanics for ArborMCP
and ArborACP. Its Hex package and OTP application are `arbor_rpc`, and its module
namespace is `Arbor.RPC.*`.

This standalone repository owns RPC source, tests and release packaging. ACP and
MCP consume it as an independent dependency. The extraction preserved 18 RPC
commits; `SOURCE_SNAPSHOT` records its ACP source revision and identical initial
subtree. Repository integration changes do not replace that source lineage.

Version `1.0.0-rc.5` is the release candidate for downstream migration testing, with a
source-built native subprocess backend. The original `2.0.0-rc.1` is retired;
its archive and tag remain available. Stable promotion requires the remaining
qualification and continuous 48-hour soak. See the
[ExMCP migration guide](https://github.com/trust-arbor/arbor_mcp/blob/master/docs/guides/MIGRATING_V1_TO_V2.md).

## Start here

- [Quickstart](docs/QUICKSTART.md): capture a command, read newline frames, and
  build a JSON-RPC envelope using the public API.
- [Troubleshooting](docs/TROUBLESHOOTING.md): compiler, executable, pressure,
  timeout and cleanup failures.
- [Development](docs/DEVELOPMENT.md): tests, documentation and installed/release
  archive checks.
- [Changelog](CHANGELOG.md): release changes and remaining qualification.

Use ArborMCP or ArborACP when your application needs their protocol negotiation,
request validation and session behavior. Declare ArborRPC directly when your own
code calls `Arbor.RPC.*`, even if a protocol package already depends on it.

## Installation

The Elixir minimum is 1.17. On macOS/Darwin and Linux, source installation
builds the native subprocess helper when a C17 compiler is available. Without
one, installation warns and continues: JSON-RPC and framing work, and
`Arbor.RPC.Subprocess` returns `{:error, :native_helper_unavailable}`. Set
`ARBOR_RPC_NATIVE=required` (or `config :arbor_rpc, native_helper: :required`)
when your application needs subprocesses and should fail the build instead.
Assembled releases use the helper without a runtime compiler. Windows native
subprocess operations are unsupported. See
[source build requirements](#source-build-and-remaining-gates) for the platform
and cleanup limits.

Install the published RC with a reproducible Hex dependency:

```elixir
defp deps do
  [{:arbor_rpc, "== 1.0.0-rc.5"}]
end
```

Run `mix deps.get`. For source development, clone the default `main` branch and
optionally use `{:arbor_rpc, path: "../arbor_rpc"}`. JSON-RPC/framing starts no
native process; source installation builds the helper on supported platforms
when a compiler is available.

## AI agent guidance

The package ships [usage rules](usage-rules.md) for supported APIs, subprocess
ownership, deadlines, framing and cleanup. They are also an ExDoc guide.
Downstream projects with [UsageRules](https://usage-rules.hexdocs.pm/readme.html)
installed as optional development tooling can add this to their `mix.exs`
project configuration:

```elixir
usage_rules: [file: "AGENTS.md", usage_rules: [:arbor_rpc]]
```

Then run `mix usage_rules.sync`. Add other Arbor packages you use to the list.
UsageRules 1.2 requires Elixir 1.18 or newer; shipping these rules adds no
dependency and preserves ArborRPC's Elixir 1.17 minimum.

## Public API map

| Module | Use |
|---|---|
| `Arbor.RPC.JSONRPC` | Construct envelopes and decompose unvalidated messages; the protocol wrapper supplies validation. |
| `Arbor.RPC.Framing` | Decode LF-delimited bytes with a per-frame limit; the caller bounds its delivery queue. |
| `Arbor.RPC.StdioFraming` | Read/write UTF-8 line frames through an IO device's current encoding. |
| `Arbor.RPC.PortEnvironment` | Apply the shared child-environment and release-PATH policy. |
| `Arbor.RPC.Subprocess` | Own a native child, write bounded input, send stdin EOF, capture finite output and inspect cleanup receipts; `available?/0` reports whether the helper is installed. |
| `Arbor.RPC.FramedStream` | Consume subprocess output through pull reads or acknowledged push delivery. |
| `Arbor.RPC.Subprocess.Receipt` | Interpret a retained child/group cleanup observation. |

Keep subprocess handles and framing state opaque. Protocol integrations should
use these public modules rather than calling the private Actor, Guardian or
write-admission implementation.

## Native lifecycle contract

`Arbor.RPC.Subprocess` returns an opaque handle with a fresh generation. Its
Actor frames output; its Guardian owns the helper Port from launch. The native
helper is the sole parent of the vendor executable. It preserves literal argv,
child environment/cwd, stdin and stdout bytes. Vendor PID/status are distinct
from helper PID/status; public PID diagnostics describe the vendor child.

The native parent observes exit without reaping (`waitid` with `WNOWAIT`). It
retains the owned child's identity until all TERM/KILL paths are permanently
disabled, then reaps. Group mode verifies that child as its private group leader.
After reap it only polls `kill(-original_pgid, 0)` within the remaining budget:
ESRCH establishes targeted-group absence at that observation; occupied, reused,
permission-denied or expired observations remain unconfirmed. No signal occurs
post-reap and no command accepts a caller-supplied PID/PGID. Descendants that
change group/session are outside targeted-group cleanup; arbitrary process-tree
containment is not claimed.

Cleanup closes the child's stdin first. TERM follows only if the child outlives
`:eof_grace` (250 ms), and KILL follows `:term_grace` (100 ms), all within
`:cleanup_timeout` (500 ms). A child that exits on EOF, as MCP and ACP servers
should, is never signalled. In group mode, once the leader has exited, the rest
of its group is signalled without the EOF grace. A stream failure (an oversized
frame, mailbox pressure, a helper protocol error) also skips the EOF grace, so the
error reaches readers promptly. KILL is always sent before the budget ends,
even when the helper wakes late. An omitted `:eof_grace` shrinks
to fit a smaller budget; `eof_grace: 0` restores immediate TERM.
`close_input/1` sends EOF without closing: bytes from writes that already
returned `:ok` reach the child first, later writes return `{:error, :closed}`,
and output stays readable until the child exits.

`close/1` remains finite and reports known failure. Actor death alone cannot
confirm cleanup. `cleanup_receipt/1` returns a typed receipt distinguishing direct
child reaping, targeted-group absence, vendor/helper status and failure reason.
The Guardian retains it for `:receipt_retention` (default 5 seconds), then stops.
Repeated close uses that receipt; after expiry/loss it returns
`:cleanup_status_unavailable`, rather than inventing success. A close-call timeout
retains its error and force-stops only the matching private Actor generation;
the Guardian continues owned native cleanup. Guardian/helper death or receipt
loss is explicitly unconfirmed.

## Delivery and pressure

`FramedStream.next/2` pulls newline frames; `next_until/3` preserves one original
monotonic deadline across protocol filtering. Explicit zero polls use
`buffered_only: true` and their original cutoff. Push subscribers use a bounded
window and ACK after processing:

```elixir
{:ok, child} = Arbor.RPC.Subprocess.open(["/path/to/agent"], process_group: true)
:ok = Arbor.RPC.FramedStream.subscribe(child, self(), window: 1)
generation = Arbor.RPC.Subprocess.identity(child)

receive do
  {:arbor_rpc, ^generation, {:frame, token, bytes}} ->
    consume_frame(bytes)
    :ok = Arbor.RPC.FramedStream.ack(child, token)

  {:arbor_rpc, ^generation, {:closed, reason, unfinished_bytes}} ->
    handle_protocol_close(reason, unfinished_bytes)
end
```

Here `consume_frame/1` and `handle_protocol_close/2` are application callbacks.
The subscriber must remain alive, acknowledge only after processing, and close
the child when finished. The [quickstart](docs/QUICKSTART.md) includes a complete
pull example with explicit cleanup. Pull reads and a push subscriber are mutually
exclusive; `FramedStream.next/2` defaults to `:infinity`, so pass a finite timeout
when a blocked read must return within an application budget.

Queued and unacknowledged frames share count/byte limits. A native data credit
permits one chunk of at most 16 KiB before Actor framing admission. Cleanup and
terminal/control packets have reserved finite capacity and progress without a
returned data credit. Output remains collectible after observed vendor exit;
EOF/final bytes, cleanup receipt and helper exit are separate events.

A full queue applies backpressure. The rest of the chunk waits, its credit is
not returned, and the child blocks on its output pipe until a reader or an
acknowledgement makes room, so a burst larger than `:max_queue_frames` (1024)
or `:max_queue_bytes` (4 MiB) arrives complete and in order. Before
`1.0.0-rc.5` such a burst closed the child with `:queue_frame_limit` or
`:queue_byte_limit`. A consumer that stops reading now stalls the child instead
of failing it; use your protocol's request timeouts to notice. Oversized frames
and input chunks, and a frame larger than `:max_queue_bytes`, retain their
explicit errors and accepted prefix frames.

The queue limits are hard caps only while the child is running. A child that
has exited cannot wait on its pipe, and the helper keeps that pipe for
`:closed_retention` (5 seconds) and no longer. So once the child exits, its
remaining output is taken into the queue without waiting for readers, up to a
fixed allowance of 131,072 frames and 1 MiB beyond `:max_queue_frames` and
`:max_queue_bytes`. The allowance is not configurable. It is sized for the
default 64 KiB pipe plus the 16 KiB chunk in flight, even when every byte is
an empty line. Output beyond it (a descendant that outlives the child and
keeps writing, or a pipe enlarged beyond the default and filled with very
short lines) is held back again, and whatever has not been read when
`:closed_retention` ends is dropped with `{:final_output_unconfirmed, status}`.

When the child exits or the stream fails, frames already queued stay
collectible while a reader keeps taking them. That drain expires, with
`{:drain_timeout, reason}`, only when the reader has been idle for
`:closed_retention`; before `1.0.0-rc.5` it expired that long after the close
whether or not a reader was collecting. An explicit `close/1` and the owner's
death still discard queued frames at once.

Supported writes reserve aggregate count/byte credit before owner retention or
mailbox entry. Defaults are `max_pending_writes: 64` and
`max_pending_write_bytes: 4_194_304`, including reservation metadata, alongside
`max_write_bytes: 1_048_576` per write. Valid iodata is detached after the logical
size check; small subbinaries cannot retain large backing binaries in the
ledger. A coalesced payload-free wake and one maintenance timer replace
per-caller payload messages. Busy capacity returns `{:error, :backpressure}`,
as can two callers racing for the last credit. The Actor's immutable configuration is what applies; forged facade limits
cannot raise it. Arbitrary raw same-VM sends/private Actor calls remain outside this
supported mailbox boundary.

Normal writes use one original `cleanup_timeout + 1000` ms call cutoff through
validation, admission, queueing and the final native command check. Queued work
cannot execute after deadline or producer death. A caller suspended through a
queued success gets timeout and no late alias replies. Hidden `call/3` retains
its explicit `:infinity` host opt-in, outside the finite managed-call guarantee;
aggregate credit still bounds retention, and the nested native admission
attempt remains finite.

The private write handoff reloads the published binary after claiming ownership
and verifies the same phase, producer and original deadline. This prevents a
reserved entry's earlier empty payload snapshot from reaching the native writer
without changing public write limits or completion accounting.

Timeout or caller death releases only work proven not to have started. Once a
write starts, uncertainty remains charged until an actual native ACK or proven
pre-command rejection. An authoritative later ACK can release a timed-out
caller's credit; it cannot make that caller's timeout become success. Actor
DOWN destroys only its BEAM ledger. The existing retained Guardian receipt is
required to certify owned child/group cleanup. Native `:ok` confirms bounded
helper stdin admission, not vendor consumption: admitted bytes can reach stdin
later. The separate single native command packet and helper stdin queue are
bounded by the per-write cap. Kernel pipes, OTP Port-driver allocation,
caller-owned input/mailboxes and application-retained output are outside these
counters. Iodata traversal/materialization and ledger bookkeeping are
cooperative, not a hard per-call CPU/RSS guarantee. Broader platform, blocked
write/reaping and total-memory measurement remain release gates.

## Finite utilities

`Subprocess.capture/2` returns `{:ok, original_output_bytes, vendor_exit_status}`.
The capturing caller owns the child. Defaults are one 5-second read deadline and
1 MiB of total output, including CR, LF, blank lines and unfinished EOF bytes.
Nonzero vendor status is returned for caller interpretation. Byte overflow is
`:output_too_large`; mailbox pressure remains explicit. Truncated
output is never successful. Known cleanup failure includes the original capture
reason. Cleanup has a separate finite budget after read expiry, plus finite Actor
scheduling allowance. PATH, isolation, environment overrides, cwd, stderr and
group policy match `open/2`.

## Source build and remaining gates

The custom Mix compiler builds reviewed `c_src/subprocess_helper.c` with a C17
compiler on macOS/Darwin and Linux. It runs during RPC source installation,
including transitive MCP/ACP installation for HTTP-only, BEAM-only or other use
that never opens a subprocess. `CC` selects an executable; compiler flags and argv are
fixed, without shell command strings; a `CC` containing arguments is a build
error in every policy. Warnings are errors only when building this
repository itself, so a newer compiler cannot break a dependency install.
`ARBOR_RPC_NATIVE` (or `config :arbor_rpc, native_helper: ...`) selects the policy:

| Policy | Without a working compiler |
|---|---|
| `auto` (default) | Warn, continue, and report `:native_helper_unavailable` at runtime. |
| `required` | Fail the build. |
| `skip` | Never build or ship a helper, even with a compiler. |

Mix does not track these settings, so run `mix deps.compile arbor_rpc --force`
after changing them or installing a compiler. The executable is built into
`_build/<env>/lib/arbor_rpc/priv/native/`, so every environment and `MIX_TARGET`
gets its own build, and a read-only dependency directory works. Its rebuild
stamp covers the source, compiler path and `--version`, flags and architecture.
The executable is excluded from Hex source archives; no prebuilt helper is
promised. Assembled releases must include that built helper; release/runtime
lookup uses `:code.priv_dir(:arbor_rpc)`. An installed runtime never invokes a
compiler. Framing/JSON-RPC do not start a helper. Missing helper and unsupported
platform errors remain explicit; there is no numeric PID fallback or NIF.

Windows native subprocess operations are explicitly unsupported; the compiler
skips the helper on unsupported platforms (unless `required`) and framing
remains available. A
Windows backend is not required for the initial v2 release. This source-install
policy does not certify every Darwin/Linux architecture: advertise only the
matrix qualified from final source archives and installed releases. Broader
platform/pressure measurement, helper hard death and uninterruptible child exit
remain qualification gates. Escaped descendants remain outside the native
ownership contract. Stable qualification remains incomplete; the RC is available for testing.

## Standalone documentation

From this repository root, run:

```sh
MIX_ENV=dev mix deps.get
MIX_ENV=dev mix docs --warnings-as-errors
```

ExDoc is a dev-only dependency and does not run in consumer applications. Source
links use `v<version>` in `trust-arbor/arbor_rpc`, with repository-root source
paths.
This candidate uses the prospective owning `v1.0.0-rc.5` tag. New versions require
their own reviewed source and fresh tag.


## Development and source-archive checks

`mise.toml` selects the established local development toolchain. CI retains four
pinned Elixir/OTP pairs and tests the latest stable patches plus the latest stable
BEAM pair separately; see the repository's `.github/BEAM_CI.md`. RPC does not
require `ARBOR_V2_LOCAL` or a protocol workspace checkout. Leave
`ARBOR_V2_DEPS` and build/dependency overrides unset for normal Hex packaging.

```sh
mix deps.get
mix deps.compile
mix compile --warnings-as-errors --no-deps-check
MIX_ENV=test mix deps.compile
mix test --warnings-as-errors --no-deps-check
elixir scripts/check_boundaries.exs
mix hex.build
python3 scripts/check_archive_consumer.py . --expected-version 1.0.0-rc.5
```

The archive check unpacks exactly one RPC source archive into a fresh consumer,
checks its literal/Hex version and root-tag documentation metadata, compiles the
C17 helper from shipped source, and exercises exact subprocess bytes/status and
typed cleanup. It checks both installed Mix code and an assembled OTP release
with compiler lookup denied at probe time. The fixture's path dependency points
only at the unpacked archive; it is not a publishable dependency override.

RPC is packaged and released independently. Prepare a reviewed literal version
and `v<version>` tag in this repository, and qualify its own archive before
publishing it. Protocol packages declare their supported RPC version range.
For this coordinated prerelease, publish RPC before dependent ACP/MCP packages.
No tag or package publication is performed by the checks above. The historical
48-hour gate remains incomplete; repository extraction or a passing CI run does
not certify it.

## Reporting issues

Report suspected vulnerabilities through the
[private vulnerability reporting form](https://github.com/trust-arbor/arbor_rpc/security/advisories/new).
Use [GitHub issues](https://github.com/trust-arbor/arbor_rpc/issues) for other bugs
and feature requests.
