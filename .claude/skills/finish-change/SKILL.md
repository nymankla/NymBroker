---
name: finish-change
description: "The checklist that ends every code change in NymBroker — build with 0 warnings, the tests with the code-health gate, integration tests when an endpoint, store or the broker pipeline changed, the self-checking samples, a test that fails on the old code, PublicAPI files, changelog, docs and client skills, a code review of the diff — with the mechanical part as one script that stops at the first failure. Use before committing, before opening or merging a pull request, when asked whether a change is done, ready or safe to merge, and after any refactor. Never merge, push to master or report a change as done while it fails."
---

# Finish a change

A change is done when the "Definition of done" in the root `CLAUDE.md` holds, not when the code compiles. That list is the rule; this skill is how to check it.

## 1. Run the gate

```bash
G=.claude/skills/finish-change/scripts/gate.sh
bash $G                           # every change: build and unit tests
bash $G --integration             # an endpoint, a store, shared/ or the broker pipeline changed; needs Docker
bash $G --samples                 # an API or behaviour the samples use changed; can be combined
```

It stops at the first failure, and the last line is `GATE OK` only when everything passed. `--integration` runs `./scripts/test-all.ps1` instead of the plain `dotnet test`; run it in the background, it is slow. **A failure means stop**: fix it and run the whole gate again. Never chain a commit or merge after it with `;`; use `&&`, or read `GATE OK` first.

What usually fails, and the fix (never the workaround):

- **Code health** (`CodeHealthTests`): a method over 30 lines, cyclomatic 10, cognitive 15, nesting 2 or 4 parameters. Split it. An entry in `CodeHealthTests.Exceptions` needs a reason why splitting would make the code worse. When an excepted method improves, lower its ceiling or remove the entry; the test fails until you do.
- **RS0016 / RS0017**: the public API changed. Add the line to that project's `PublicAPI.Unshipped.txt` (a removal as `*REMOVED*<line>`); never delete from `PublicAPI.Shipped.txt`. If you did not mean to change the public API, make the member `internal`.
- **An analyzer or nullable warning**: fix the code. Don't suppress it or lower a severity.
- **IL2xxx / IL3xxx** (trimming, AOT): use a generated `JsonSerializerContext` or `[DynamicallyAccessedMembers]`; see "AOT" in `NymBroker.Core/CLAUDE.md`.

`dotnet format --verify-no-changes` is not in the gate: it fails on existing code, which aligns columns on purpose. Don't run `dotnet format` on the solution; it would rewrite files you didn't change.

## 2. Check what the gate can't

- **Tests that prove the change.** New behaviour and fixed bugs need a test that fails on the old code. Check it: commit or save your work, set only the production file back (`git diff <file> > <scratchpad>/fix.patch`, `git checkout <file>`), run that one test, see it fail, then `git apply` the patch. A pure refactor needs no new tests if the existing ones cover the paths; say which.
- **Integration**: SQLite and Memory prove nothing about the other databases' SQL, locking or types, or about a broker's settlement. If Docker can't run, say that the integration tests were not run.
- **The other packages of the family**: a fix in one SQL endpoint or store often belongs in all four. Check them, and put the test in the shared contract class.
- **The wire contract**: the envelope, config type names, metric names and stored enum values must stay readable by older versions. A change is breaking.
- **`CHANGELOG.md`**: an entry under `[Unreleased]` for anything a user of the packages notices; **Breaking** with the migration.
- **Docs**: `docs/` for user-visible behaviour, `skills/*/SKILL.md` when the API or setup they describe changed, and the project's folder `CLAUDE.md` when its internals changed. Links in `README.md` must be absolute.
- **Samples that need a server** (RabbitMQ, SQL Server, ElasticMQ; listed in the root `CLAUDE.md`): run the ones that use the changed API.
- **Hot path** (`ProcessAsync`, serialization, sends): the [benchmark](../../../docs/benchmarks.md) before and after.
- **The running dashboard**, for UI changes the tests can't see: open it through `samples/NymBroker.WebSample`, and say plainly when you didn't.

## 3. Review the change

When the gate passes and the points above are done, run the built-in `code-review high` skill with `--include-nits` on the diff, before the commit. Skip it only when no code or configuration changed, and say so.

- **Check each finding in the code** before you act on it; a review can be wrong. Fix the real ones that this change caused, nits too when the fix is small.
- **After a fix, run the gate again**, and review again if the fix changed behaviour.
- **Tell the user** about every finding you did not fix, with the reason. A bug that was there before gets its own issue if the user wants one, not a place in this branch.
- Leave the level as it is. `max` and `ultra` are costly: only when the user asks.

A review doesn't replace the gate or the tests, and a clean one doesn't prove that the change works.

## 4. Commit, pull request, merge

- Branch first, from `master`. One issue or concern per branch. The commit message explains why and ends with `Fixes #NN` when it closes an issue.
- Commit, push and open a pull request only when the user asked for it. The body lists what changed, any behaviour change and migration, the checks with their numbers, the review findings left open, and what was **not** run.
- CI repeats the build and unit tests on Linux and adds the Native AOT app and packing. It does **not** run the integration tests or the samples, so a green check doesn't replace `--integration`.
- Merge only when the user asked for it in this conversation, after `GATE OK` on the branch's final commit, a review with no open bug, and green checks (`master` is not protected, so nothing else stops a bad merge):
  ```bash
  gh pr checks <n> --repo nymankla/NymBroker --watch &&
  gh pr merge <n> --repo nymankla/NymBroker --merge --match-head-commit "$(git rev-parse HEAD)"
  ```
- Afterwards tell the user what the next release needs: changelog, PublicAPI, version level. Never bump `<Version>` here; that is `make-release`.
- If `master` turns out broken after a merge, fix it first, on its own small branch, before anything else.
