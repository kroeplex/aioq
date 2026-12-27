# CLAUDE.md — aioq

## Kroeplex shared agent instructions

Conventions common to all Kroeplex repos live in **dev-docs**, imported at the
end of this file via the committed `.dev-docs` symlink, which chains up to a
one-time per-machine link beside the repo clones.

Everything below is specific to this repo and wins over the common guide on
conflict.

## What this repo is

`aioq` is an **asyncio task queue library**: typed `async` functions that are
queued through a pluggable broker and run later, by push or by pull. See the
[README](README.md).

## Repo-specific notes

- **This repo is public.** Write everything (code, docs, issues, commit
  messages, PR titles, descriptions and comments) for a public audience.
- **Name nobody's private systems.** Don't mention a company, product or
  internal service that uses aioq, nor link to its repos, tickets or chats, in
  the repo or on GitHub. Say what a user needs in general terms, and make
  examples neutral (`send_welcome_email`, `user_id`).
- **Issue tracker:** [`docs/issues/`](docs/issues/); regenerate its index with
  `scripts/render_issues`.

## Common agent guide (auto-imported once `.dev-docs` is linked)

@.dev-docs/docs/agent-guide/README.md
