# Configuration Reference

This file owns the configuration schema, defaults, constraints, and path
effects. Operational sequences belong in [Operations](OPERATIONS.md).

The default file is:

```text
~/.config/agent-session-vault/config.toml
```

Pass `--config <path>` before the top-level command to load another file. A
missing file is valid and uses defaults. Unknown tables, unknown fields, wrong
types, and incomplete source entries are rejected so retired configuration
cannot silently change runtime behavior. Only the fields below are current.

## `[paths]`

| Field | Default | Meaning |
| --- | --- | --- |
| `home` | current process home | Authoritative local user home used to discover live client roots and local Tokscale credentials |
| `workspace_root` | `<home>/workspace` | Immediate child projects inspected for project-scoped `.codex` roots |
| `import_root` | `<home>/.config/tokscale/imports` | Append-only local and Fleet projection imports |
| `projection_home` | `<home>/.config/tokscale/projection-home` | Isolated HOME passed to Tokscale; live client roots are forbidden here |
| `local_workspace_extras` | `<home>/.config/tokscale/local-workspace-extras` | Explicit local Codex ingests; only namespaces with `sync-state.json` enter the Tokscale view |
| `stable_root` | `<home>/agent-session-vault/stable` | Packed, verified stable analytics copy and manifest |

All values are paths. `~` is expanded when loaded. Relative archive source
paths are resolved below `home`; other path fields should be absolute or
home-relative.

## `[archive]`

| Field | Default | Constraint and meaning |
| --- | --- | --- |
| `root` | `<home>/agent-session-vault/archive` | Filesystem or mounted NAS root hosting the `restic` repository (`repo/`), snapshot manifests, catalog segments, and receipts |
| `cadence_days` | `14` | Positive fallback interval for `archive-cycle --due-only`. See [early triggers](OPERATIONS.md#full-fidelity-archive) |
| `cold_age_days` | `30` | Non-negative integer for local prune eligibility and the default Antigravity cold-file threshold for `--due-only` |
| `staging_root` | `<home>/.cache/agent-session-vault/archive-staging` | Snapshot construction area and local `restic` cache; `archive-cycle` removes its own cycle directory after all sources verify, while incomplete verification leaves it for diagnosis |
| `machine_id_path` | `<home>/.config/agent-session-vault/machine-id` | Stable locally generated archive identity |
| `password_file` | `<home>/.config/agent-session-vault/restic-password` | Local `0600` password file for `restic` archive and stable repositories (auto-generated on `archive init` or `storage mirror-stable` unless `RESTIC_PASSWORD` / `RESTIC_PASSWORD_FILE` / `RESTIC_PASSWORD_COMMAND` is set in the environment; never stored inside the archive or stable root) |
| `source_paths` | automatic | Explicit archive source roots; see below |
| `require_quiescent_for_prune` | `true` | Reject prune planning when a Codex source reports scan warnings. Antigravity skips only the affected unstable sessions |

When `source_paths` is absent or empty, archive discovery uses `<home>/.codex`
and each existing immediate `<workspace_root>/<project>/.codex`. Each source
contributes only regular, non-symlink `sessions/**/*.jsonl`,
`archived_sessions/**/*.jsonl`, their `.gz` and `.zst` variants, and
`session_index.jsonl`.

The compact string form assigns the default `kind = "codex_home"`:

```toml
[archive]
source_paths = ["~/.codex", "~/workspace/project/.codex"]
```

An explicit list replaces automatic discovery. Table entries require `path`
and support an optional `label`. The accepted kinds are `codex_home`
(the default), `project_root`, `antigravity_root`, `claude_code`, `openclaw_root`,
`file_tree`, and `sqlite_tree`. A source can set a non-negative integer `cold_age_days`.
Antigravity uses it for pruning and `--due-only`, falling back to
`[archive].cold_age_days` when omitted.

```toml
[archive]
source_paths = [
  { path = "~/.codex", kind = "codex_home", label = "home" },
  { path = "~/workspace/project/.codex", kind = "project_root", label = "project" },
  { path = "~/.gemini/antigravity", kind = "antigravity_root", cold_age_days = 30 },
  { path = "~/.gemini/antigravity-cli", kind = "antigravity_root" },
  { path = "~/.gemini/antigravity-ide", kind = "antigravity_root" },
  { path = "~/.claude/projects", kind = "claude_code" },
  { path = "~/.openclaw", kind = "openclaw_root", label = "openclaw" },
]
```

Each Antigravity root is indexed as `client = "antigravity"`. Archived paths
preserve `.gemini/<relative-path>` for roots under `<home>/.gemini`, or use
`antigravity/<label-or-root-name>` elsewhere. Claude Code roots are indexed as
`client = "claude"` and use `.claude/<relative-path>` under `<home>/.claude`,
or `claude/<label-or-root-name>` elsewhere. OpenClaw roots are indexed as
`client = "openclaw"` and use `.openclaw/<relative-path>` for roots at or under
`<home>/.openclaw`, or `openclaw/<label-or-root-name>` elsewhere.

An explicitly configured `kind = "file_tree"` archives all regular non-symlink
files under that source as opaque `client = "files"` records. This supports
one-time consolidation of historical supporting files into the same verified
archive format. It is never auto-discovered or included in Codex analytics.
Use a separate `--config` for a one-time import so temporary sources do not
become recurring inputs. Query and restore these records with `--client files`;
the default `codex` client and its restricted file selection remain unchanged.

An explicitly configured `kind = "sqlite_tree"` archives a recurring directory
containing live SQLite databases (such as desktop app MCP/settings stores) as
archive-only `client = "files"` records under `files/<label-or-name>/...`.
Valid SQLite files are captured with online-consistent `backup()` snapshots
normalized to `journal_mode=DELETE` and checked with `PRAGMA quick_check(1)`,
skipping their `-wal`, `-shm`, and `-journal` sidecars and `.DS_Store`. Like
`file_tree`, `sqlite_tree` sources are never pruned or included in analytics.

## Effective Readback

Use the CLI to see the resolved configuration consumed by the process:

```bash
agent-session-vault config --json
```

This readback includes only current `[paths]` and `[archive]` fields. Fleet
nodes, routes, admission, and transport do not belong in this configuration.

## Tokscale Exporter

The default qualified package is `tokscale@4.18.0`, which supports current
OpenClaw SQLite and compressed history. `AGENT_SESSION_VAULT_TOKSCALE_PACKAGE`
explicitly overrides the package for `tokscale exec`; versions older than
4.18.0 are not qualified for these OpenClaw inputs. The daily runner resolves
npm latest on every run instead of using the default pin.
