# Aside desktop task history (opt-in)

Aside is a Chromium-based AI browser for macOS and Windows whose agent runs
browser and desktop tasks in the user's signed-in sites. The provider reads its
local task history passively. It never starts Aside, calls its CLI, reads
account files or contacts a model.

## Where history lives

Inspected read-only (names, schema and key shapes only, no content) on an
Aside 2.0.2651 app with daemon 2.26.1222.1923, macOS arm64, December 2026:

- `~/.aside/u/<n>/` is one directory per local account (`u0`, `u1` in the
  CLI). On Windows the same layout sits under `%USERPROFILE%\.aside`.
  Aside's `ASIDE_HOME` moves the whole home; environment discovery follows
  it when it is absolute (Aside resolves a relative one against its own
  working directory and does not expand `~`). The override only picks where
  to scan: `~/.aside/u` stays the default root, so a database keeps the same
  task IDs through `ASIDE_HOME` as through an explicit root.
- `bayside.sqlite` (WAL) is the task event store. `bayside_sessions(session,
  tree, last_seq, open)` lists streams. `bayside_events(session, seq, epoch,
  at, kind, body)` holds ordered JSON events keyed by `(session, seq)`.
  `bayside_turns`, `bayside_leases`, `bayside_blobs`, `bayside_media_refs`
  and `bayside_indexed` are bookkeeping or media and are not read.
- `message` events wrap a pi-ai message (`assistant` with content, usage and
  `stopReason`, or `toolResult` with `toolCallId`/`isError`). `input` events
  wrap the user's prompt. `custom` events carry `aside.session` metadata
  (title, cwd, model, trigger, status, createdAt), `aside.message` site-skill
  system text or turn lifecycle, and migration records. `turnStart`,
  `turnEnd` and `profile` are control events.
- A stream whose latest event is `delete` is a tombstone. Ephemeral CLI
  tasks, which Aside deletes after 15 idle minutes unless "Save tasks" is on,
  end this way. Child streams (`<tree>/.<suffix>`) without messages are
  internal.
- The same account directory holds `settings.json`, `credentials.json`,
  `passwords/`, `state.db` and memory. None of them is read or watched.

Aside 1.x wrote `sessions/<date>_<id>/messages.jsonl`. On first launch Aside 2
imports those into `bayside.sqlite` (`aside.migrated` / `aside.v1-migration`
events) and removes the folders, so only the 2.x store is admitted.

## Acquisition

- Off by default: environment discovery needs `AI_HIST_ASIDE=1`, and an
  embedder can name the root explicitly (`provider_roots.aside`). Aside tasks
  record browsing on signed-in mail, banking and admin sites.
- Each account database is read inside one read-only deferred transaction
  (`sqlite_snapshot`), after its WAL/SHM sidecars are validated, and the
  schema is checked before any query. The stamp covers the database and WAL.
- The ledger session ID is `<namespace>:<account>:<hex(native id)>`, where
  the namespace is `default` for the canonical root and a root hash
  otherwise.
- Events are projected onto the Pi v3 envelope and written by the shared Pi
  writer: user prompts become history, assistant text and thinking become
  events, `toolCall`/`toolResult` join by native call ID, assistant usage is
  per-message with reported cost, and every other event is a bounded marker
  whose kind is the custom type or `aside.<kind>`. Message IDs are
  synthesized from the native sequence (`e<seq>`).
- A full sweep enumerates live streams on one snapshot. It retires sessions
  recorded at that database which are no longer live (deleted in Aside), and
  retires a database's sessions only when the database is confirmed missing
  under an accessible root.

## Not claimed

No resume, relationships, file edits, image bytes, browser state, routines,
channel inboxes or Context Awareness captures. Child-stream lineage stays in
the header marker. The fixture is synthetic, written against the native DDL;
no real task content was copied.
