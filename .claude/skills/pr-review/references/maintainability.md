# Maintainability pass

Read this for the maintainability pass (Review Process, step 3). The checklists in
`SKILL.md` judge each added line against a local rule. The probes here judge what a
line *does to the codebase*: where a fix belongs, what a deletion lost, and whether a
line or test changes anything at all. A line can pass every checklist rule and
still fail every probe.

These findings carry as much weight as correctness findings. Most defects that review
catches don't change behavior; they make the next change harder. A PR that works but
leaves the code harder to follow costs every later change, so review as the person who
will maintain this code for years.

Run every probe on every PR that changes code. Each probe names the input it needs.
Record each probe's result in the review document's **Design and Maintainability**
section, including "nothing found".

## Inputs

- The diff, read in both directions: added lines **and** removed lines.
- The base version of every changed file (`git show <base>:<path>`), not only the hunks.
  `<base>` is `git merge-base <base-branch> <head>`, not the base branch's current tip.
  A later tip would mix other merged PRs into the diff.
- A checkout of the PR head, so you can run tests on head and on base.

Do not use the correctness analysis as input. A "✅ Correct" verdict answers whether
the code works. These probes ask whether it should exist in this form.

## The probes

### 0. Shape: can this be shorter and flatter?

For each function the PR adds or changes, ask whether a plainer structure exists: fewer
nesting levels, fewer lines, fewer flags. Use the moves in the development skill's
"Shape pass" (`.claude/skills/development/SKILL.md`), in that order.

- Report a finding only with the rewritten code in hand. Post it as a `suggestion` block
  when it fits in the diff hunk, or in `<details>` when it doesn't.
- The lint limits (`gocognit` 15, `revive` nesting) are ceilings, not targets. Code
  under them can still be a finding.
- Look at the whole function, not only the added lines. When new lines deepen an
  already nested function, the finding is the function.

### 1. Root cause: is this the place where the problem lives?

For each fix, name the function where the bug actually lives, then grep every caller
of that function.

- The PR changes one caller while the faulty function serves others. That is a
  finding, even if this caller is now correct.
- The PR bypasses a helper, or adds a comment explaining why it can't use one. That
  helper is a trap. The finding is the trap; ask for the helper to be fixed or renamed.
- **A comment that explains a workaround is not a fix.** Never suggest "add a comment
  explaining why" as the resolution for a trap. Suggest removing the trap, and offer
  the comment only as a fallback.

Example: a test stops calling `MakeAndSend…`, because that helper quietly rewrites
endorsements based on the *expected* statuses. Asking for a comment on the bypass
leaves the trap for the next caller. The finding: the helper must build every
transaction the same way, and the rewrite moves to a method whose name says so.

### 2. Counterfactual deletion: does this line change anything?

For each added check, wait, wrap, `select`, assertion, retry, field, parameter or
config knob, ask: *if we delete it, which test fails or which behavior changes?*

- Nothing changes. Then it is dead weight, and the finding is "drop it".
- Typical cases:
  - a wrap on an error path that never fires;
  - a `select` whose every branch includes `default`;
  - a sum that is always zero;
  - a timeout context inside an already bounded `Eventually`;
  - an assertion that can't fail because the fixture guarantees it;
  - a config field or template parameter that only ever carries one constant.
- Prove it: trace the reachable values, or delete the line in a scratch copy and run
  the tests. State which one you did.

### 3. Test validity: does the test fail without the fix?

For each new or changed regression test:

- **Run it on the base commit.** It must fail there. A regression test that passes on
  base is a Major finding, because it gives false confidence. Report the command you
  ran and its result.
- Check what the assertion measures:
  - **Production behavior.** Good.
  - **The test's own fixture**, e.g. it stores 5 and then asserts 5. That is a finding.
  - **A hand-built input standing in for a real one**, e.g. a hand-made `PgError` when a
    DB-backed test already gets the real code. That is a finding.
- Prefer tests that go through the public entry point that an observer would use.
  Flag tests that drive an internal helper with hand-built inputs, when an
  integration-level test already covers the same behavior.

### 4. Mock fidelity: does the mock behave like the real service?

For each change under `mock/**`, open the real implementation it stands in for. List
every piece of state the mock writes (counters, next-block numbers, caches). For each
one, find the code in the real service that writes the same state, and compare when
and why it changes.

- The mock does something the real service never does, e.g. it advances state
  that the real service only changes on an explicit call. That is a finding, even if
  the current tests pass. A mock that drifts from the real service makes the tests
  check a system that does not exist.
- The mock adds bookkeeping that the real service does not have. Ask whether a
  simpler fixed value gives the same result for every real call sequence.

### 5. Removed and moved comments: did the reason survive?

List every comment the diff removes or moves. For each one:

- Did the *reason* it gave survive **next to the code it explains**? A reason that
  moved into a helper, a doc file, or a different branch no longer explains this code.
  Flag it, and suggest restoring the reason in place (shorter wording is fine).
  Shorter wording that now sits above a *different* check counts as lost. Check each
  surviving reason against the line it explains, not against the old text.
- Was it removed because the code it explained is gone? Then removing it is correct.

Then read every **added or changed** comment against the code under it:

- Does it say what the code does, or the opposite for some inputs?
- Is it longer than the reason needs? The flow it narrates belongs in the test steps
  or the docs.
- Does it name the constraint that actually limits the code, or a nearby one?

### 6. Sibling consistency: does this concept mean the same thing everywhere?

When the PR changes how a shared concept is set or read, grep every other place that
sets or reads it. Shared concepts include a metric, a status, a state flag, "connected",
"idle", or a retry budget.

- One place now uses a different meaning than the rest. That is a finding. Offer the
  two consistent options: revert the exception, or apply the new meaning everywhere.

### 7. Reading the control flow: does it read the way it runs?

Flag constructs whose usual reading differs from what they do here:

- a `break` that only skips the rest of one iteration (it reads as "stop the batch");
- a loop that always runs once;
- a `select` that never blocks;
- a flag set and checked in one place only.

Suggest the construct a reader expects (`continue`, a `case`, a plain call). Check
that a test pins the behavior; if none does, suggest the assertion.

### 8. Duplication beyond Go

Apply the 3+ repeat rule from `SKILL.md` to everything in the diff:

- CI workflow jobs that differ only in a matrix value;
- Makefile targets;
- YAML templates;
- test setup blocks.

Also check whether an existing structure (a CI matrix, a helper, a table) could
absorb the new copy instead.

## Reporting

- **Prove it, or ask it.** When a probe finds something you can't prove, post it as a
  question that names what you checked: "What event do these lines protect against?
  I found no caller that can reach them." Do not drop it. Hard Rule #2 forbids
  stating an unverified claim as fact; it does not forbid asking.
- **Severity:**
  - **Major:** a trap left in place (probe 1), or a regression test that passes on base
    (probe 3).
  - **Minor:** most other probe findings.
  - **Nit:** only when the fix is a deletion with no behavior change.
- **A drop reason needs the same evidence as a finding.** "This could race" or "a
  caller might depend on it" is a hypothesis. Before dropping a finding for that
  reason, find the callers and check under what conditions they run. If you can't
  confirm the reason, post the finding as a question instead.
- **Considered and dropped:** every probe hit you decide not to post goes into the
  review document's **Considered and Dropped** section, with the reason. The user
  reviews that list before posting and may promote items.
