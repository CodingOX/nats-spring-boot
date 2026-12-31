# Issue tracker: GitHub

Issues and specs for `CodingOX/nats-spring-boot` live as GitHub issues. Use the `gh` CLI for all operations.

## Conventions

- **Create an issue**: `gh issue create --title "..." --body "..."`. For multi-line bodies, prefer `--body-file <file>` or piping to `--body-file -` (POSIX shells can use a heredoc; Windows PowerShell can use `@' ... '@ | gh issue create --title "..." --body-file -`).
- **Read an issue**: `gh issue view <number> --json number,title,body,labels,comments`.
- **List issues**: `gh issue list --state open --json number,title,body,labels,comments --jq '[.[] | {number, title, body, labels: [.labels[].name], comments: [.comments[].body]}]'` with appropriate `--label` and `--state` filters. (On Windows CMD / PowerShell 5.1, quote escaping in `--jq` expressions can break; prefer `--json number,title,body,labels,comments` and parse with `ConvertFrom-Json` or Python.)
- **Comment on an issue**: `gh issue comment <number> --body "..."`
- **Apply / remove labels**: `gh issue edit <number> --add-label "..."` / `--remove-label "..."`
- **Close**: post the explanation with `gh issue comment <number> --body "..."`, then `gh issue close <number>`. On an already-closed issue, `gh issue close --comment` drops the comment and still exits 0.

Infer the repo from `git remote -v` — `gh` does this automatically when run inside a clone.

File issues only into the user's own repo. Never file into `mattpocock/skills` (the repo these skills come from) unless the user owns it. In a fork, `gh` can default to the upstream parent, so before the first `gh issue create` of a session, check the target with `gh repo view --json nameWithOwner` and confirm it with the user if it is not their repo.

## Parent / child vs blocking

Parent/child is **ownership** (sub-issue), not a start-gate. Blocking is a separate native edge.

### Write (only with tracker write authorization)

Modern `gh` flags from `gh issue create --help` / `gh issue edit --help` (REST fallback below if a flag is missing):

- Create as a child: `gh issue create --parent <parent-number> --title "..." --body "..."`
- Attach later: `gh issue edit <parent-number> --add-sub-issue <child-number>`
- Native blocked-by: `gh issue create --blocked-by <n>` or `gh issue edit <child> --add-blocked-by <blocker-number>`

`--parent` / `--add-sub-issue` take an **issue number** or URL, not the GraphQL node_id.

Older `gh` without those flags, via REST:

- Sub-issue: `gh api --method POST repos/CodingOX/nats-spring-boot/issues/<parent>/sub_issues -F sub_issue_id=<child-db-id>` where `<child-db-id>` is `gh api repos/CodingOX/nats-spring-boot/issues/<n> --jq .id` (the numeric **database id**, not the `#number`).
- Blocking: `gh api --method POST repos/CodingOX/nats-spring-boot/issues/<child>/dependencies/blocked_by -F issue_id=<blocker-db-id>`

Do not invent extra `gh issue` subcommands.

### Read-back (required after write)

```bash
gh issue view <n> --json number,id,parent,subIssues,blockedBy
```

`gh issue view --json id` returns the GraphQL node ID; it is **not** the numeric REST database `id`. For REST `sub_issue_id` / `issue_id`, read the numeric value with `gh api repos/CodingOX/nats-spring-boot/issues/<n> --jq .id`. On read-back, confirm `parent`, `subIssues`, and `blockedBy`; if the installed `gh` cannot query them, keep the body `Blocked by` section as the source of truth and do not claim the native edge was verified.

If native sub-issues or dependencies are unavailable (404/403/unsupported), degrade to body text:

- Child: `Part of #<parent>` at the top
- Blocking: `Blocked by: #<n>` at the top

and mark that body line as the **unique source of truth**. Do not claim native edges exist.

If body text and native edges conflict, stop and verify with the user; do not overwrite tracker edges from the body.

## `/execute-ticket` occupancy

Before dispatch, live-read state, assignees, and **full comments** (read with `gh issue view` and fetch every page of comments; never treat a local cache as the remote ticket). On-demand lifecycle and conflict rules: `references/execution-lifecycle.md` relative to the loaded `execute-ticket` skill root (`SKILL.md` directory). Do not hardcode install paths. This is **not** an atomic lock.

**Occupied** (exclude): issue closed; another assignee; or comments contain an unfinished `execute-ticket:v1` claim/takeover, even under the same account. An open ticket with `finish` pending closure is for reconciliation only.

- **Named-ticket dispatch:** stop. Do not start work.
- **Batch:** skip that ticket and **do not release downstream**.
- **Resume:** only when remote and local repo, ticket, assignee, and `execution_id` all match and active conflicts are excluded.
- **Takeover:** explicit user authorization and a **new** `execution_id`.

For a new claim, run `execution_record.py claim` in the target repository **before any tracker write** (arguments in the lifecycle guide). Stop on failure. Pin the returned execution ID and set the assignee and applicable process state.

Append one structured remote comment (`takeover` uses `action=takeover` and `previous_id` of the old id; `finish` reuses the same `execution_id`):

```bash
gh issue comment <number> --body 'execute-ticket:v1 {"action":"claim","execution_id":"<uuid>","owner":"<login>","branch":"<branch>","started_at":"<ISO8601>","previous_id":null}'
```

Re-read state, assignees and all comments and run `execution_record.py verify` with the unique active ID just read and the pinned ID. On failure preserve the record and do not start work. If GitHub is unreachable, do not impersonate occupancy from an offline copy.

## When a skill says "publish to the issue tracker"

Create a GitHub issue.

## When a skill says "fetch the relevant ticket"

Read it as in **Read an issue** above.
