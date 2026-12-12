# Contributing

Once per clone, copy the hook that adds the `Change-Id` trailer to commit messages, as Gerrit's
`commit-msg` hook does (see [Trailers](#trailers)):

```sh
cp .githooks/commit-msg .git/hooks/
```

Run `./check.sh --test` before committing: formatting, clippy, docs and the tests (CI runs the
same, plus Miri, the MSRV and the Valkey comparison).

## Commits

One change per commit, complete on its own: it builds and the tests pass.

- A fix goes in with the test that shows the bug, in the same commit.
- Group a series by crate, or by kind of change (one lint, one refactoring), whichever reads
  better. Changes to the same piece of code stay in one commit.
- Scripts and tooling (`check.sh`, CI) are committed apart from code changes.

## Commit messages

```
vkv-raft: a member that does not answer no longer holds up the others

NetTransport held one async lock over the connections to all members
while it connected to one. A connect to a member whose host does not
answer hangs until the timeout, and meanwhile every call to the other
members waited too: heartbeats and appends included.

Now each member has its own slot, locked while connecting.

The test connects to a listener that never answers the handshake and
checks that a call to a healthy member meanwhile takes under 500 ms.

Change-Id: I0123456789abcdef0123456789abcdef01234567
```

### Subject

- `<area>: <what is different now>`. The area is the crate (`vkv-core`, `vkv-raft`, ...),
  several separated by commas (`vkv, vkv-mm`), `crates` for all of them, or the file or tool
  (`check.sh`, `CI`, `README`, `codec`).
- Say what changed in behaviour, not what was done to the code: "a WAL record over 4 GiB is
  refused, not written with a wrong length", not "fix cast in wal.rs".
- Lower case after the colon, no full stop, at most about 72 characters.

### Body

Wrapped at 72 characters, plain prose; lists where there are several separate points.

- **Why**: what was wrong or missing, and when it matters (the failure, its trigger, its
  effect).
- **What** changed, in terms of the code: types, functions, the approach. Not a replay of the
  diff.
- **Tests**: what the new test checks, and that it fails without the change.
- **Measurements**, if the change is about performance: what was measured, how (benchmark,
  threads, value sizes, rounds), and the result, including where nothing changed. No numbers
  that were not measured.
- What is left out or still open, if a reader would otherwise expect it.

### References

- Refer to other commits by their **Change-Id**, never by git hash: hashes change with every
  rebase. Look it up with
  `git log -1 --format='%(trailers:key=Change-Id,valueonly)' <rev>`, and write it as
  `(Change-Id I9e39a9df5dfe8a0bc80fcc803009c97c6fd96d51)`.
- Refer to code by its name (`Shard::put`, `NetTransport::conn`), to tests by their function
  name, to commands and options as written (`SET ... KEEPTTL`, `--miri`).

### Trailers

Every commit ends with a `Change-Id:` trailer: `I` followed by 40 hex digits, made once and kept
when the commit is amended or rebased. Other commits refer to it, and it identifies a change
across rebases.

- The hook in `.githooks/commit-msg` adds one to a message that has none and keeps an existing
  one.
- Commits made without the hook get theirs afterwards, all at once:
  `git rebase --exec 'git commit --amend --no-edit' <base>`.
- A commit split in two: give the second part a new one (delete its `Change-Id` line, and the
  hook adds a new one).
