# CLAUDE.md

@AGENTS.md

The project's `handoff.md` is a private note. It is not in the repo.

## Commands

```bash
uv sync
uv run pytest
uv run ruff check .
uv run python demo.py
```

The implementation plan is the mini-dataspace section of
`../cv-biodiv-open-data-api/handoff.md`. Build only its approved steps. This is a
local concept inspired by IDSA and based on Dataspace Protocol 2025-1; it is not
certified or compliant.

One connector application runs as the fictional provider `ngo`, consumer
`university`, or consumer `tours`. All three use HTTPS on loopback, separate
SQLite databases, EdDSA JWT authentication, and a signed trust list. Generated
secrets are local demo material and stay ignored by git.
