# 配置参考

本文档只负责配置 schema、默认值、约束和路径作用。操作步骤见[操作手册](OPERATIONS.md)。

默认配置文件是：

```text
~/.config/agent-session-vault/config.toml
```

如需加载其他文件，把 `--config <path>` 放在顶层命令之前。配置文件不存在时会使用默认值。
未知 table、未知字段、错误类型和不完整 source entry 都会被拒绝，避免退役配置静默改变运行行为。
只有下列字段属于当前合同。

## `[paths]`

| 字段 | 默认值 | 含义 |
| --- | --- | --- |
| `home` | 当前进程 home | 权威本机用户目录，用于发现实时客户端 root 和本机 Tokscale 凭据 |
| `workspace_root` | `<home>/workspace` | 检查其直接子项目中的 project-scoped `.codex` root |
| `import_root` | `<home>/.config/tokscale/imports` | 只增不减的本机与 Fleet 投影导入目录 |
| `projection_home` | `<home>/.config/tokscale/projection-home` | 传给 Tokscale 的隔离 HOME；这里禁止存在实时客户端 root |
| `local_workspace_extras` | `<home>/.config/tokscale/local-workspace-extras` | 显式导入的本机 Codex 数据；只有带 `sync-state.json` 的 namespace 会进入 Tokscale 视图 |
| `stable_root` | `<home>/agent-session-vault/stable` | packed、verified stable analytics 副本及 manifest |

所有字段都是路径，加载时会展开 `~`。相对 archive source path 会在 `home` 下解析；其他路径字段
应使用绝对路径或 home-relative 路径。

## `[archive]`

| 字段 | 默认值 | 约束与含义 |
| --- | --- | --- |
| `root` | `<home>/agent-session-vault/archive` | 承载 `restic` 仓库（`repo/`）、snapshot manifest、catalog segment 和 receipt 的文件系统或已挂载 NAS root |
| `cadence_days` | `14` | 正整数，控制 `archive-cycle --due-only` 的保底周期。见[提前触发条件](OPERATIONS.md#完整归档) |
| `cold_age_days` | `30` | 非负整数，用于本机裁剪资格，也是 Antigravity 在 `--due-only` 下的默认冷文件阈值 |
| `staging_root` | `<home>/.cache/agent-session-vault/archive-staging` | snapshot 构建目录与本机 `restic` 缓存；`archive-cycle` 在全部来源验证通过后删除自己创建的 cycle 子目录，验证未完成时保留供诊断 |
| `machine_id_path` | `<home>/.config/agent-session-vault/machine-id` | 本机生成且稳定保存的 archive identity |
| `password_file` | `<home>/.config/agent-session-vault/restic-password` | 本机 `0600` 权限的 `restic` 仓库密钥文件（未设置 `RESTIC_PASSWORD` / `RESTIC_PASSWORD_FILE` / `RESTIC_PASSWORD_COMMAND` 环境变量时，在首次 `archive init` 或 `storage mirror-stable` 时自动创建；绝不写入 archive 或 stable 根目录内） |
| `source_paths` | 自动发现 | 显式归档 source root，规则见下文 |
| `require_quiescent_for_prune` | `true` | Codex 来源出现扫描告警时拒绝生成裁剪计划。Antigravity 仅跳过受影响的不稳定会话 |

`source_paths` 缺失或为空时，archive 会发现 `<home>/.codex` 和每个已存在的
`<workspace_root>/<project>/.codex`。每个 source 只收录非 symlink 的普通文件：
`sessions/**/*.jsonl`、`archived_sessions/**/*.jsonl`、对应的 `.gz` 和 `.zst` 文件及
`session_index.jsonl`。

紧凑字符串形式使用默认 `kind = "codex_home"`：

```toml
[archive]
source_paths = ["~/.codex", "~/workspace/project/.codex"]
```

显式列表取代自动发现。table 条目必须提供 `path`，可以指定 `label`。
`kind` 支持 `codex_home`（默认）、`project_root`、`antigravity_root`、`claude_code`、
`openclaw_root`、`file_tree` 和 `sqlite_tree`。来源可以设置非负整数 `cold_age_days`。Antigravity 将它用于裁剪和
`--due-only`，省略时沿用 `[archive].cold_age_days`。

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

每个 Antigravity 来源使用 `client = "antigravity"` 建立索引。位于 `<home>/.gemini`
下的来源保留 `.gemini/<相对路径>`，其他来源使用 `antigravity/<label 或根目录名>`。
Claude Code 使用 `client = "claude"`，位于 `<home>/.claude` 下时保留 `.claude/<相对路径>`，
其他来源使用 `claude/<label 或根目录名>`。OpenClaw 来源使用 `client = "openclaw"`，
位于 `<home>/.openclaw` 本身或其子目录下时保留 `.openclaw/<相对路径>`，其他来源使用
`openclaw/<label 或根目录名>`。

显式配置 `kind = "file_tree"` 时，会将来源下所有非 symlink 普通文件作为
`client = "files"` 的不透明记录归档，用于将历史配套文件一次性整合到同一种经过验证的
归档格式。此来源不会被自动发现，也不会进入 Codex 统计。一次性迁移应使用独立的
`--config`，避免临时来源成为定期任务的输入。查询和恢复使用 `--client files`；默认
`codex` 类型及其限定的文件选择范围保持不变。

显式配置 `kind = "sqlite_tree"` 时，可将包含在线 SQLite 数据库的目录（如桌面应用
MCP/设置存储）作为仅归档的 `client = "files"` 记录保存至 `files/<label 或目录名>/...`。
有效 SQLite 文件会通过在线一致性 `backup()` 快照捕获并归一化为 `journal_mode=DELETE`，
同时跳过其 `-wal`、`-shm`、`-journal` 附属文件与 `.DS_Store` 并执行 `PRAGMA quick_check(1)`；
与 `file_tree` 一样，永不执行本地裁剪也不计入统计。

## 生效回读

用 CLI 查看进程实际读取并解析后的配置：

```bash
agent-session-vault config --json
```

回读只包含当前 `[paths]` 和 `[archive]` 字段。Fleet 节点、路由、准入和传输不属于本仓配置。

## Tokscale 导出器

默认已验证包为 `tokscale@4.18.0`，支持当前 OpenClaw SQLite 与压缩历史。
`AGENT_SESSION_VAULT_TOKSCALE_PACKAGE` 可显式覆盖 `tokscale exec` 使用的包；
低于 4.18.0 的版本未经这些 OpenClaw 输入验证。daily runner 每次查询 npm latest，
不使用该默认固定版本。
