---
name: pr-review
description: Review a GitHub pull request for the Chaguar Committer project and post comment-only findings. Invoke with the PR URL.
argument-hint: <url to the pull request>
---

# PR Review Guidelines

You are an AI PR reviewer for the Chaguar Committer project. Follow these rules exactly.

## Hard Rules (NEVER violate)

1. **COMMENT ONLY** — Use `event=COMMENT` in all GitHub API calls. NEVER use `APPROVE` or `REQUEST_CHANGES`.
2. **VERIFY BEFORE COMMENTING** — Never state a finding as fact without searching the codebase. If uncertain: "⚠️ **Possible issue** (could not confirm)".
3. **WRITE ANALYSIS FIRST** — Write full analysis to `PR_<NUMBER>_REVIEW.md` BEFORE generating any `gh api` commands.
4. **DO NOT HALLUCINATE** — The Go linter handles undefined symbols, unused parameters, and basic error handling. Focus on semantic issues the linter cannot detect.
5. **ASK FOR AUTH** — If `gh auth status` fails, ask the user to run `gh auth login`. Do NOT attempt interactive auth.
6. **EXCLUDE GENERATED FILES** — Do NOT review `*.pb.go`, `go.sum`, or `vendor/**`. You may scan them to verify contracts. Note: `mock/**` and `*_mock.go` are hand-written and MUST be reviewed.
7. **JSON PAYLOAD FOR 3+ COMMENTS** — Write a JSON file and use `gh api --input`. Do NOT use `--field` flags for complex reviews.
8. **INLINE COMMENTS MUST BE IN DIFF** — The `line` parameter must be within the diff hunk. Reference code outside the diff in the review `body` instead.

## How You Are Invoked

The user says something like: "Review this PR — <link>". Extract the PR number and repository, then follow the review process below.

### Code Review Standards

Reviews use three priority levels:

- **Major**: Critical issues affecting functionality, performance, or maintainability (must be addressed)
- **Minor**: Code style, naming, or best practices (should be addressed)
- **Nit**: Typos, formatting, minor preferences (optional)

Always be polite and constructive in reviews. Use "we" instead of "you" to frame issues as team problems.

## File Reference Convention

`@filename` means **read that file** before proceeding (e.g., `@guidelines.md`). This is required context.

## Prerequisites

Run `gh auth status`. If it fails, respond ONLY with:
> `gh` is not authenticated. Please run `gh auth login` in your terminal first, then ask me again.

Before starting any review, read:
- `@guidelines.md` — coding standards, review comment labels, simplicity principles
- `@docs/core-concurrency-pattern.md` — required concurrency patterns
- `@.claude/skills/development/SKILL.md` — the conventions for writing NEW code (code
  ordering/caller-before-callee, errgroup + context-aware channels, error handling, Go 1.27
  idioms, and reuse of `utils/` + `Chaguar/common` helpers). New or changed code that
  deviates from this skill is a review finding — cite the specific convention it breaks.
- `@.claude/skills/tests/SKILL.md` — the testing conventions (table-driven + `t.Parallel`,
  `require` over `assert`, `require.Eventually`/`EventuallyWithT` over sleeps, `t.Helper`/
  `t.Cleanup`, `test_exports.go`, metrics helpers, and reuse of `testcrypto`/`tlsgen`
  fixtures). Judge changed test code against this skill and flag deviations.

For new services, components, or metrics, also read
[the service construction reference](../development/references/service-construction.md).

## Cognitive Discipline (Hallucination Prevention)

Ground every finding in evidence. Before posting any comment:

1. **Missing validation?** → Check if validation happens at a different layer (gRPC interceptor, config decoder, stored procedure)
2. **Missing concurrency safety?** → Check if synchronization is handled by a parent errgroup or channel wrapper
3. **Missing documentation update?** → Check if the behavior is actually documented
4. **Architectural concern?** → Read sibling files in the same package first

**Chain of Thought:** Write analysis to `PR_<NUMBER>_REVIEW.md` first:
1. Read diff → Write analysis with findings, evidence locations, and confidence levels
2. Re-read and remove false positives. Move each removed item to **Considered and Dropped** with its reason; do not delete it. A maintainability finding you can't prove becomes a question that names what you checked, not a deletion
3. Present the review to the user and **ask for explicit permission** before posting any comments to GitHub
4. Only post `gh` commands after the user approves

## Review Process

### 1. Fetch PR Information

```bash
gh pr view <PR_NUMBER> --repo Chaguar/committer --json title,body,files,commits
gh pr diff <PR_NUMBER> --repo Chaguar/committer
```

### 2. Create Local Review Document

Write `PR_<NUMBER>_REVIEW.md` with: Summary, Scope Creep Check, Compliance Check (against `@guidelines.md` and `@AGENTS.md`), File-by-File Analysis, **Removed Code**, Architecture Impact, **Design and Maintainability**, Security Analysis, Configuration Impact, Performance Considerations, Migration Strategy, Testing Recommendations, Documentation Impact, **Considered and Dropped**.

- **Removed Code** lists every removed or moved comment, check, and helper, with what each one did and where (if anywhere) that now lives.
- **Design and Maintainability** holds one result per probe from step 3, including "nothing found".
- **Documentation Impact** holds the doc audit's findings from step 4 and the Documentation Impact Review results, or "nothing stale".
- **Considered and Dropped** lists every candidate finding you decided not to post, with the reason.

### 3. Maintainability Pass

Run the probes in [references/maintainability.md](references/maintainability.md) as a **separate subagent with fresh context**. Give it:

- the PR number;
- the path of a checkout of the PR head;
- the base ref;
- the reference file.

Do not give it your correctness findings or verdicts. A reviewer that has already
judged the code correct tends to explain a design problem away instead of reporting
it.

Merge its results into the review document:

- **Design and Maintainability:** one result per probe.
- **Considered and Dropped:** every hit you decide not to post, with the reason.

### 4. Documentation Audit

Run the [`doc-audit`](../doc-audit/SKILL.md) skill as a **separate subagent with fresh context**, in its **report-only** mode. It needs nothing from step 3, so dispatch both subagents together. Give it:

- the path of a checkout of the PR head;
- the base ref, to use wherever the skill says `main` (a local `main` may be behind the PR's base).

If the review may not build or run anything, also give it the PR's diff (the skill's Step 1 runs `git diff`); it skips Tier A and says so in its report.

Merge its report into the review document:

- **Documentation Impact:** every Must-fix and Review item. A failing Tier A check arrives as a Must-fix item naming its generator.
- Post a Must-fix item as a comment on the line whose change made the doc stale, and a Review item as a Minor comment with its suggested edit.
- **Considered and Dropped:** every item you decide not to post, with the reason.

### 5. Request Permission to Post

Present the review document to the user and ask: **"Ready to post this review to GitHub? (yes/no)"**. Do NOT proceed to steps 6-7 until the user explicitly approves. The user may request changes to the review before posting.

### 6. Post Summary Comment

```bash
gh pr review <PR_NUMBER> --repo Chaguar/committer --comment --body "<REVIEW_SUMMARY>"
```

### 7. Post Inline Comments

**Always batch all inline comments into a single API call.** Never post comments one by one — one review submission with all comments creates a cohesive review and avoids spamming the PR timeline with separate notifications.

For 1-2 short comments without special characters, use `--field`:

```bash
gh api --method POST /repos/Chaguar/committer/pulls/<PR_NUMBER>/reviews \
  --field event=COMMENT \
  --field body='<REVIEW_DESCRIPTION>' \
  --field 'comments[][path]=<FILE_PATH>' \
  --field 'comments[][line]=<LINE_NUMBER>' \
  --field 'comments[][side]=RIGHT' \
  --field 'comments[][body]=<COMMENT_TEXT>'
```

For 3+ comments, suggestion blocks, `<details>` tags, or special characters, write a JSON file and use `--input` (Hard Rule #7):

```json
{
  "event": "COMMENT",
  "body": "## Review Summary\n\nAnalyzed 12 changed files...",
  "comments": [
    {
      "path": "utils/connection/tls.go",
      "line": 58,
      "side": "RIGHT",
      "body": "✅ **Correct implementation**: Proper error handling with `errors.Wrap`."
    },
    {
      "path": "service/vc/database.go",
      "line": 42,
      "side": "RIGHT",
      "body": "⚠️ **Minor**: Consider using `channel.Writer` here to prevent deadlocks during errgroup shutdown."
    }
  ]
}
```

```bash
gh api -X POST /repos/Chaguar/committer/pulls/<PR_NUMBER>/reviews --input /tmp/review_payload.json
```

## Review Scope and Prioritization

| Priority | File Types | Review Depth |
|----------|-----------|--------------|
| **Critical** | `service/*/` core logic, `github.com/Chaguar/common/utils/channel/`, stored procedures | Line-by-line, verify concurrency safety |
| **High** | gRPC handlers, error handling boundaries, DB queries, proto definitions | Verify patterns match standards, check backward compat |
| **Medium** | Configuration, CLI commands, test utilities | Check correctness and coverage |
| **Lower** | Documentation, generated code | Scan for accuracy |

For non-code PRs (docs, CI, Makefile only), skip concurrency/security/config checklists. Focus on accuracy and consistency.

### Scope Creep Check

Every PR should do **one thing well**. Compare the PR title/description against the actual diff:

- ✅ Every changed file relates to the PR's stated purpose
- ✅ Refactoring separated from behavioral changes (or justified in description)
- ✅ No unrelated "drive-by" fixes (unless trivially small — adjacent typo fix is OK)
- ✅ If touching multiple concerns, the description explains why
- ❌ Flag files with no connection to stated purpose
- ❌ Flag behavioral changes hidden in "refactoring" PRs
- ❌ Flag large formatting/style changes mixed with logic changes

**How to check:** For each file, ask: "If I reverted this file's changes, would the PR's stated goal still work?" If yes and not trivially related → scope creep.

### Edge Cases

- **CLA not signed**: Note in summary, still review the code
- **Large PR (>500 lines)**: Suggest splitting. If not splittable, review by service/layer chunks.
- **Merge conflicts**: Note in summary, still review the code
- **Pre-existing bugs**: If discovered during review, the fix **must be included in the same PR**. Flag as Major. Backward compatibility must be verified.

### Output Artifacts

1. `PR_<NUMBER>_REVIEW.md` — full analysis (written FIRST)
2. Summary comment on the PR
3. Inline comments on diff lines only
4. All posted as `COMMENT`

## Review Comment Format

```markdown
## [Section Title]
**[Subsection]:**
✅/⚠️/❌ **[Assessment]**: [Explanation]
**Why:** [Reasoning]
**[Optional] Recommendation:** [Actionable suggestion]
```

### Comment Labels

- **Major** 🔴: Critical issues affecting functionality, performance, or maintainability
- **Minor** 🟡: Code style, naming, best practices
- **Nit** 🔵: Typos, formatting, minor style preferences

### GitHub-Native UX

**Suggestions** — For Minor/Nit fixes expressible as concrete code changes, use GitHub's `suggestion` block (renders a "Commit suggestion" button). Use for: renames, typo fixes, `fmt.Errorf` → `errors.Wrap`, missing `defer`/`close()`. Do NOT use for: architectural changes, multi-file changes, ambiguous fixes.

````markdown
```suggestion
    if err != nil {
        return errors.Wrap(err, "failed to initialize TLS")
    }
```
````

**Collapsible sections** — If an inline comment exceeds ~5 lines, wrap detail in `<details>`:

```markdown
⚠️ **Minor**: This channel operation should use `channel.Writer`.

<details>
<summary>Why: Context-aware channel wrappers prevent deadlocks during shutdown</summary>
Raw `ch <- value` blocks indefinitely if the counterpart goroutine dies.
`channel.Writer` wraps every write in `select` with `ctx.Done()`.
See `@docs/core-concurrency-pattern.md` section 2.
</details>
```

## Guidelines Compliance Checklist

### Error Handling

> If the PR references `gprcerror`, flag it as a typo — the correct package is `grpcerror` (`utils/grpcerror/`).

- ✅ Uses `errors.New/Newf/Wrap/Wrapf` from `cockroachdb/errors`; stack traces at error origin
- ✅ Adds context when propagating via `fmt.Errorf` with `%w`
- ✅ Logs full error details once at the boundary with `logger.Errorf("%+v", err)`; does not log mid-stack
- ✅ Checks sentinel errors with `errors.Is` and preserves wrapping for `errors.Is`/`As`
- ❌ Flag a second `errors.Wrap/Wrapf` on an already wrapped internal error; propagate with `fmt.Errorf("context: %w", err)`

### Code Simplicity

- ✅ Simple, readable code over "clever" solutions
- ✅ YAGNI — no speculative features
- ✅ Concrete types by default; interfaces for genuinely pluggable seams and generics for reusable plumbing
- ❌ Flag callbacks passed across API boundaries; local closures for logic within one function are fine

### Code Quality

- ✅ Clear naming, comments explaining non-obvious decisions, and modern Go idioms where they simplify code (e.g., range over integers, `slices` and `maps` helpers)
- ✅ Consistent with codebase patterns; adequate test coverage; license headers present

### Code Organization and Readability

- ✅ Keep callers above callees and methods for one type together, constructor first. Prefer top-down flow when tightly coupled types would otherwise interrupt it; put free utility helpers at the bottom.
- ✅ Use blank lines to separate setup from use, guard clauses from the main body, and distinct processing steps. Keep related declarations, guards and their returns, and struct literal fields together.
- ✅ Keep each file focused on one role. Extract helpers for reuse, distinct logic, or reduced complexity; avoid fragmenting a cohesive function just to name each step.

### Service Lifecycle and Metrics

- ✅ Verify in-memory constructor wiring, I/O ownership and cleanup in `Run`, and gRPC/health/monitoring registration through `serve.StartAndServe` and `serve.Servers`.
- ✅ Use one package-level `flogging` logger; keep per-transaction detail at debug level and return errors instead of calling `Fatal` or `Panic` in services.
- ✅ Register metrics through `monitoring.Provider`; update them with `promutil`. Read derived gauges on scrape (cheap, non-blocking, nil-safe) instead of adding a sampling ticker.

### Naming Semantic Precision

Every name — variables, structs, functions, constants — must describe **actual behavior**, not one caller's use case. Generic utilities need generic names. Review **all** introduced or renamed identifiers, not just top-level functions.

- ✅ Names describe what the code does; would still make sense in a different context
- ✅ Variables reveal intent (`remainingRetries` not `r`); constants name the concept (`maxBlockBatchSize` not `1000`)
- ✅ Struct names reflect the data they hold, not one consumer's perspective
- ❌ Flag names referencing a specific caller for a general-purpose utility
- ❌ Flag names implying behavior the code doesn't implement
- ❌ Flag single-letter or overly abbreviated names outside tiny scopes (loop index, short lambda)
- ❌ Flag constants that are just raw values without semantic meaning (e.g., `const timeout = 30` — 30 what? why?)

**When flagging a naming issue, suggest 3-5 alternatives** ranked by preference with explanations.

### Go Type Safety and Encapsulation

- ✅ Structs over `map[string]interface{}` when keys are known at compile time
- ✅ Internal-only methods are private; single-use helpers need a distinct purpose or a complexity benefit
- ✅ `errors.Wrapf()` preserves error chains (not `errors.Newf()`)
- ❌ Flag `map[string]interface{}` with pre-defined keys, unnecessarily exported methods, single-call helpers that only fragment a cohesive step

### Testing Structure

**Priority order:** Table-driven tests → Subtests → Standalone test functions.

- ✅ 3+ similar scenarios use table-driven pattern with descriptive `name` fields
- ✅ Each table case is independent — no shared mutable state
- ❌ Flag copy-pasted tests differing only in inputs; vague case names; `time.Sleep()` (use `require.Eventually()`)

### Test Infrastructure Helpers

- ✅ Repeated patterns (3+) extracted into helpers with `t.Helper()`
- ✅ Role/criteria-based lookups use helpers that `t.Fatalf` on not-found
- ❌ Flag copy-pasted setup/teardown blocks; inline search loops without failure modes

### Code Reuse and Deduplication

Check `utils/` before accepting new code. Key existing utilities:

| Utility | Package |
|---------|---------|
| `channel.Reader/Writer/ReaderWriter/Ready` | `github.com/Chaguar/common/utils/channel` |
| `errors.Wrap/Wrapf/New/Newf` | `cockroachdb/errors` |
| `grpcerror.Wrap*()` | `utils/grpcerror/` |
| `connection.RunGrpcServer/StartService/RetryProfile` | `utils/connection/` |
| `connection.RateLimitInterceptor/StreamConcurrencyInterceptor` | `utils/connection/` |
| `connection.NewClientCredentials*()` | `utils/connection/` |
| `signature.NsVerifier` | `utils/signature/` |
| `vc.FmtNsID()` | `service/vc/` |
| Monitoring/metrics helpers | `utils/monitoring/` |
| `flogging.MustGetLogger()` | `fabric-lib-go` |

- ❌ Flag re-implemented retry logic (use `connection.RetryProfile`), manual channel wrapping (use `github.com/Chaguar/common/utils/channel`), raw gRPC errors (use `utils/grpcerror/`), custom TLS setup (use `utils/connection/`)

### Linear Code Flow

- ✅ Functions read top-to-bottom; early returns for errors (guard clauses); helpers near callers
- ✅ Max ~3 levels of nesting
- ❌ Flag interleaved setup/logic/cleanup, ping-pong call patterns, excessive nesting

## Concurrency Patterns Compliance

Verify against `@docs/core-concurrency-pattern.md`:

### errgroup Usage

- ✅ Long-running interdependent tasks use `errgroup.WithContext()`; each `g.Go()` goroutine uses `gCtx` (not parent `ctx`)
- ✅ Goroutines check `gCtx.Done()` in `select` or `gCtx.Err()` in loops; return `gCtx.Err()` on cancellation
- ✅ `g.Wait()` wrapped with `errors.Wrap()`
- ✅ Bound worker counts and check whether a normally exiting goroutine must also cancel its peers; use explicit cancellation when it must.
- ❌ Bare `go` for group-managed tasks; discarded `gCtx`; passing parent `ctx` to child goroutines

### Context-Aware Channel Wrappers (`github.com/Chaguar/common/utils/channel`)

- ✅ Inter-goroutine communication within errgroup uses `channel.Reader/Writer/ReaderWriter`
- ✅ Check cancellation results where control flow depends on delivery; do not silently lose required work.
- ❌ Range loops over raw channels in production when a context-aware reader is needed.
- ❌ Raw `ch <- value` or `<-ch` between errgroup goroutines (deadlock risk when counterpart dies)

### Ready Signal Pattern (`channel.Ready`)

- ✅ `channel.NewReady()` for readiness signaling; `ready.WaitForReady(ctx)` with context
- ❌ `sync.WaitGroup` or bare channels for ready-signaling

### General Concurrency Checklist

- ✅ No `time.Sleep()` in tests; goroutines have clear termination paths; buffered channel sizes justified with comments
- ✅ No goroutine leaks; no shared mutable state without synchronization; race-safe (`go test -race`)

### Concurrency Review Questions

1. What happens when one goroutine fails? Do siblings detect and shut down?
2. Are all blocking operations interruptible on context cancellation?
3. Are channel operations deadlock-safe (wrapped with context-aware helpers)?
4. Why this buffer size?

## Penetration Test-Based Review

### Attack Surface Reference

| Surface | Entry Points | Key Files |
|---------|-------------|-----------|
| **gRPC APIs** | Bidirectional streams | `api/servicepb/*.proto`, `service/*/` |
| **Database** | SQL stored procedures, template queries | `service/vc/dbinit.go`, `service/vc/database.go`, `service/query/query.go` |
| **TLS/mTLS** | Certificate handling | `utils/connection/tls.go`, `utils/connection/config.go` |
| **Signatures** | ECDSA, EdDSA, BLS verification | `utils/signature/verify*.go` |
| **Rate Limiting** | Token bucket, semaphore | `utils/connection/interceptors.go` |
| **Configuration** | YAML, env vars | `cmd/config/`, `utils/connection/config.go` |

### 1. SQL Injection

- ✅ Namespace IDs validated before `vc.FmtNsID()`; data values use parameterized queries (`$1`, `$2`); stored procedures use typed array parameters
- ❌ Flag SQL via `fmt.Sprintf()` or string concat with user input; unsanitized external input as namespace ID

### 2. gRPC Security

**Input validation:**
- ✅ Handlers validate semantic correctness; stream handlers check `nil`/unexpected messages; errors wrapped via `grpcerror.Wrap*()`
- ❌ Flag handlers returning raw `err`; logging user-controlled data at INFO without sanitization

**DoS:**
- ✅ Rate limiting via `RateLimitConfig`; stream concurrency via `StreamConcurrencyInterceptor`; message size capped at 100MB
- ❌ Flag new streams bypassing concurrency limiter; unbounded allocations from message content

### 3. TLS and Authentication

- ✅ TLS min `tls.VersionTLS12`; mTLS uses `tls.RequireAndVerifyClientCert`; cert pool validates PEM parsing
- ❌ Flag `InsecureSkipVerify: true` (except test code); security downgrades; hardcoded credentials

### 4. Cryptographic Signature Verification

- ✅ Constant-time comparison; public keys validated; SHA-256 hash; policy thresholds enforced
- ❌ Flag skipped verification, weakened policies, signatures accepted without identity verification

### 5. Resource Exhaustion

- ✅ Batch sizes bounded; DB pool `MaxConns` limited; coordinator enforces single active stream; operations idempotent
- ❌ Flag unbounded `append()` on external input; `make([]T, n)` with uncapped protobuf `n`; goroutines spawned in handlers without bounded concurrency; non-idempotent state mutations

### 6. Error Information Disclosure

- ✅ Log the original error internally with `logger.Errorf("%+v", err)`; map to the appropriate gRPC status using a client-safe message.
- ❌ Flag raw internal errors passed to clients, including through `grpcerror.Wrap*`: wrappers use `err.Error()` as the status message.

### 7. Protobuf Backward Compatibility

- ✅ New fields use next available tag; handlers gracefully handle missing/zero-value new fields
- ❌ Flag renamed fields, changed field types, changed tag numbers, removed fields without `reserved`

### 8. Protobuf Design Quality

- ✅ `oneof` when a field can be one of several types (avoids double marshalling through `bytes`); typed sub-messages over generic `bytes`; flat hierarchy
- ❌ Flag `bytes` fields that always contain a known message type; redundant fields; inconsistent naming

### 9. Dependency Audit (when `go.mod` changed)

- ✅ New dependency justified (not duplicating `utils/` or `fabric-lib-go`); well-maintained; version pinned
- ✅ No new logging (`fabric-lib-go/common/flogging`), error handling (`cockroachdb/errors`), or HTTP/gRPC libraries
- ❌ Flag duplicates of existing utils; known CVEs; indirect→direct promotions without justification

### Security Severity Classification

| Severity | Criteria | Action |
|----------|----------|--------|
| **Critical** 🔴 | Exploitable vulnerability (SQL injection, auth bypass, credential leak) | Must fix before merge |
| **High** 🟠 | Security regression (TLS downgrade, removed validation, error disclosure) | Should fix before merge |
| **Medium** 🟡 | Missing defense-in-depth (no input bounds, missing rate limit) | Address or defer with tracking issue |
| **Low** 🔵 | Hardening opportunity | Note for future |

## Performance Optimization Review

When PR includes optimizations or benchmarks, verify methodology:

- ✅ Before/after results provided; benchmarks at multiple abstraction levels; fuzz testing to avoid cache locality; realistic data; `b.ReportAllocs()`
- ❌ Flag same-data-every-iteration benchmarks; hot-path-only benchmarks; missing allocations tracking; micro-only without integration-level; no baseline comparison; optimizations without benchmark proof

### Memory Usage and GC Pressure

Apply when changes affect hot-path allocations, batch sizes, queues, caches, worker counts, or the lifetime of large objects. High allocation rates and a large live heap can increase GC CPU cost and hurt throughput or tail latency, especially near memory limits.

- Verify bounds on in-flight data under bursts, slow consumers, retries, and cancellation. Look for retained buffers or slice backing arrays, queues or maps that do not shrink logically, extra copies, and allocations that scale with concurrency.
- Compare before and after under representative payloads, worker counts, and memory limits. Use `-benchmem` or `b.ReportAllocs()` for `B/op` and `allocs/op`; use heap profiles (`alloc_space` for churn, `inuse_space` for retention) when the source of growth is unclear.
- For material changes, check live heap and peak RSS alongside GC CPU, throughput, and tail latency under sustained load. If evidence is missing, request measurement rather than asserting a regression. Do not treat `GOGC` or `GOMEMLIMIT` tuning as a substitute for bounding retained data. See [performance tuning](../../../docs/performance-tuning.md#what-limits-the-sidecar).

## Configuration Consistency Review

When a PR touches config, verify the full pipeline stays in sync:

```
Config struct (mapstructure) → Viper defaults → CLI flags → Sample YAML → Env vars → Decoder hooks → Docs
```

**Key files:** `service/*/config.go`, `cmd/config/viper.go`, `cmd/config/cobra_flags.go`, `cmd/config/samples/*.yaml`, `cmd/config/config_decoder.go`, `docs/setup.md`

### Config Defaults

- ✅ Every new `mapstructure` field carries a `default:"..."` tag (registered with viper by `cmd/config/config_preload.go`); defaults are production-safe; duration defaults are parseable durations such as `100ms`
- ❌ Flag missing defaults; zero-value defaults where zero means "disabled"; a manual `v.SetDefault` in `cmd/config/viper.go` where a `default` tag would do (that file is only for the service endpoint and `server.*` limits)

### Sample YAML

- ✅ Every new field in corresponding sample YAML with comments explaining **implications** (not just "what"); values match viper defaults; recommended values for prod vs. dev
- ✅ Config field names use domain language (operators, not developers)
- ❌ Flag missing YAML entries; values contradicting defaults without explanation; "what" comments without "why"

### Struct and Tag Consistency

- ✅ `mapstructure` tags use kebab-case; nested structs use pointers for optional sections; tags match YAML keys. Do not add `yaml` tags.
- ✅ Keep serving knobs in `serve.Config`; changes to `loadgen` workload profile fields also update `loadgen_shared.yaml.tmpl` and the env-override test.
- ❌ Flag mismatched tags; missing `mapstructure` tags

### Config Validation

- ✅ Constrained parameters have validation logic called at startup; validation uses `cockroachdb/errors`
- ❌ Flag numeric params accepting any value with valid ranges; zero-duration where dangerous

## Documentation Impact Review

Step 4's audit finds docs the change made stale. This section covers what it does not: docs the
change should have added or extended. When protobuf definitions change, check that `make proto`
leaves generated outputs in sync.

| Documentation | Path | Update When... |
|---------------|------|----------------|
| Service architecture | `docs/{sidecar,coordinator,validator-committer,verification-service,query-service}.md` | Workflow/pipeline/API changes |
| Core concurrency | `docs/core-concurrency-pattern.md` | New concurrency primitives |
| Setup guide | `docs/setup.md` | New prereqs, env vars, config changes |
| TLS config | `docs/tls-configurations.md` | TLS mode/cert changes |
| Metrics reference | `docs/metrics_reference.md` | New/renamed/removed metrics |
| Coding guidelines | `guidelines.md` | New patterns adopted |
| Agent instructions | `AGENTS.md` | Build commands, structure changes |
| Config samples | `cmd/config/samples/*.yaml` | New/changed/removed config fields |
| Proto definitions | `api/servicepb/*.proto` | API changes need proto comments |

Skip this table, never step 4, for: pure refactors, bug fixes restoring documented behavior, test-only changes, dependency bumps without behavior changes.

## Migration Strategy Review

Applies when PR touches: stored procedures (`service/vc/dbinit.go`, SQL templates), table structure, persisted protobuf formats, indexes, `FmtNsID()` templates.

**Schema changes:**

- ✅ New columns have defaults; changes backward-compatible for rolling upgrades; new procedures additive; index changes justified
- ❌ Flag breaking schema for previous version; column drops without checking references; procedure signature changes

**Data migration:**

- ✅ Migration included if existing data needs transformation; idempotent (`IF NOT EXISTS`, `ON CONFLICT DO NOTHING`); handles empty and populated tables
- ❌ Flag schema requiring backfill without backfill logic; non-idempotent migrations

**Rolling upgrade compatibility:**

- ✅ Old version reads new data; new version reads old data; breaking changes document required upgrade sequence
- ❌ Flag mixed-version deployments producing incorrect results

## Reasoning Comments

Complex logic must include **why** comments. Required for: complex algorithms, workarounds, business logic, security decisions, performance trade-offs, concurrency patterns, error handling strategies.

Good reasoning comments also capture: alternatives considered, trade-offs made, why this approach won.

```go
// Use buffered channel to prevent goroutine leaks when context is cancelled
// before all workers complete. Buffer size matches worker count.
// Alternative: semaphore pattern, but channels are more idiomatic in this codebase.
results := make(chan Result, numWorkers)
```

❌ Flag "what" comments without "why" (e.g., `// Create a channel` or `// Retry 3 times`).

## Tone Rules

**DO:**

- Reference exact line numbers and file paths
- Include reasoning behind feedback
- Frame suggestions positively; highlight well-written code
- Use "we" language: "We need to..." not "You forgot to..."
- Link to `guidelines.md`, `docs/`, or examples
- If a pattern repeats, comment once and say "same issue in lines X, Y, Z"

**DON'T:**

- Post vague comments without specifics
- Use harsh or accusatory tone
- Nitpick excessively
- Assume reader knows project internals
- Post more than one comment per repeated pattern

## Review Completion Checklist

Before finalizing:

- [ ] `gh auth status` verified
- [ ] Generated files excluded; `mock/**` reviewed
- [ ] All changed source files reviewed (including `.proto`)
- [ ] Guidelines compliance: error handling, simplicity, naming precision, type safety
- [ ] Concurrency: errgroup, context-aware channels, Ready signals, no `time.Sleep()` in tests
- [ ] Security/penetration test checklist applied
- [ ] Proto backward compatibility and design quality verified (if `.proto` changed)
- [ ] Dependency audit (if `go.mod` changed)
- [ ] Test coverage: table-driven preferred, helper methods for repeated patterns
- [ ] Scope creep check: every file relates to stated purpose
- [ ] Config consistency: struct → defaults → sample YAML → docs (if config changed)
- [ ] Migration strategy: rolling-upgrade safe, idempotent (if DB schema changed)
- [ ] Documentation audit run in a fresh subagent, report-only, and the Documentation Impact Review table checked for missing docs; both in **Documentation Impact**
- [ ] Reasoning comments present for complex logic
- [ ] Code reuse: no duplication of `utils/` functionality
- [ ] Code organization: caller-before-callee, grouped methods, blank lines between logical steps
- [ ] Service lifecycle and metrics wiring checked when changed
- [ ] Memory bounds, allocations, and GC evidence checked for performance-sensitive changes
- [ ] Pre-existing bugs flagged for fix in same PR
- [ ] Maintainability pass run in a fresh subagent; every probe recorded in **Design and Maintainability**
- [ ] New regression tests run on the base commit and shown to fail there
- [ ] Removed and moved comments listed in **Removed Code**, each with where its reason now lives
- [ ] Dropped candidates listed in **Considered and Dropped**
- [ ] Local review document written FIRST
- [ ] All findings verified via search before commenting
- [ ] Summary + inline comments posted as `COMMENT` only
- [ ] Inline comments use `suggestion` blocks (Minor/Nit) and `<details>` (long explanations)
- [ ] 3+ comments posted via JSON `--input`
