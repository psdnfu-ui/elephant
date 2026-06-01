---
name: elephant
description: Spark-SQL CLI for CSV/Parquet data processing — 4-crate Rust project with Arrow 54 + Parquet 54 + Rayon. Use when working on the elephant codebase, running elephant commands, adding SQL support, or implementing physical operators.
---

# Elephant

Spark-SQL CLI for CSV/Parquet data processing. Rust workspace: `elephant-common` + `elephant-storage` + `elephant-session` + `elephant` (CLI binary).

## Quick Mental Model

```
elephant-cli ──→ elephant-session ──→ elephant-storage ──→ elephant-common
                                      ↘ elephant-common
```

- **CLI** only depends on `elephant-session` (via `ElephantSession`).
- **Session** depends on `elephant-storage` traits (`DataReader` / `DataWriter`), never on storage structs.
- **Storage** depends on `elephant-common` for `FileSet`, errors, types.
- All crate boundaries use **traits**, never direct struct imports.

## CLI Commands

```sh
# Execute a single SQL statement
elephant sql "SELECT * FROM orders LIMIT 10"

# Execute SQL from a file
elephant sql -f query.sql

# Interactive TUI
elephant sql --tui

# YAML pipeline
elephant run pipeline.yaml -y
elephant run pipeline.yaml --dry-run    # validate only
elephant run pipeline.yaml --resume     # resume from checkpoint

# Workspace config
elephant env init          # create default env.toml
elephant env info          # show all config with defaults
elephant env get key       # read a key
elephant env set key val   # set a key

# Remote connections (SFTP/FTP)
elephant remote add my_sftp --host 1.2.3.4 --user admin
elephant remote list
elephant remote ping my_sftp
```

Always pass `--workspace PATH` when the default `./.workspace` is not desired.

## Supported SQL (v1)

**DDL/DML**: `CREATE TABLE` (with `OPTIONS(path=...)`), `CREATE TEMP VIEW`, `INSERT OVERWRITE/INTO`, `DROP TABLE`, `SHOW TABLES`, `DESCRIBE`, `SET`.

**SELECT**: `WHERE`, `GROUP BY`/`HAVING`, `ORDER BY`, `LIMIT`, `DISTINCT`, `JOIN` (INNER/LEFT/RIGHT), `UNION`/`UNION ALL`, `TABLESAMPLE (N ROWS | P PERCENT)`.

**Functions**: `upper`, `lower`, `trim`, `substring`, `regexp_extract`, `regexp_replace`, `json_extract`, `json_explode`, `xml_extract`, `xml_explode`, `explode`, `count`, `sum`, `avg`, `min`, `max`.

**Key restriction**: SELECT does not support `FROM 'file path'`. Must register tables first via `CREATE TABLE OPTIONS(path=...)`.

Full reference: `SQL_REFERENCE.md`.

## Development Loop

```sh
cargo check                   # fast compile check
cargo clippy                  # lint
cargo test -p elephant-session    # session unit tests
cargo test --test integration     # CLI integration tests
cargo test --workspace            # full regression
```

Before committing:
```sh
cargo check && cargo clippy
cargo test -p elephant-session
cargo test -p elephant --test run_cmd
cargo test -p elephant tui
cargo test --workspace
```

## Architecture Rules (non-negotiable)

These come from `.codewhale/restrictions.md`. Violating any of them is a hard block.

### Trait Isolation
- Cross-crate dependencies go through **traits only**, never structs.
- `elephant-session` imports `DataReader`/`DataWriter` from storage, never `CsvStorage` / `RemoteStorage`.
- CLI imports `ElephantSession`, never internal session structs.

### SQL Materialization
- `ElephantSession` / `DataFrame` may hold a lazy `LogicalPlan`.
- At the SQL statement boundary, the planner must materialize into `Table` / `FileSet`.
- CLI calls `session.sql()` only; all materialization happens inside session.

### Logging
- Always use `ctx.log().info(...)` through `ExecutionContext` trait.
- Never use `eprintln!` (except in bootstrap/main before session initialization).

### New Operator Checklist
1. Create file under `elephant-session/src/physical/operations/`
2. Implement `Operation` trait with `ctx: &mut dyn ExecutionContext`
3. Register via `define_op!` macro in `mod.rs`
4. Use `rayon::par_iter` for shard-level parallelism
5. Add SQL integration test in `tests/integration.rs`
6. Run `cargo test` — all must pass

### Execution Pipeline
```
read (size-sharded) → passthrough ops (1:1) → write (merge)
                    ↘ collect (hash re-shard) → key-dependent ops → write
```

- **Passthrough** (filter, cast, rename, transform, sample, fill_null, with_columns): inherit shard boundaries 1:1. Local FileSet only.
- **Re-shard** (collect, union): hash-based redistribution. Local FileSet only.
- **Key-dependent** (dedup, sort, join, group_by): require prior `collect(shard_by=...)` with aligned shard keys.
- **Entry** (read): size-based sharding, outputs FileSet. Remote download allowed.
- **Exit** (write): merges all shards.

## Adding SQL Statement Support

1. Normalize syntax in `elephant-session/src/sql/engine/parser.rs` if needed
2. AST → `LogicalPlan` in `sql/engine/planner.rs`
3. Add integration test in `tests/integration.rs`

## Adding DataFrame Operator

1. Extend `LogicalPlan` node in `sql/plan.rs`
2. Bridge to physical op in `session/elephant_session.rs` → `execute_plan`
3. Chain API in `sql/dataframe.rs`

## Version Management

```sh
./bump-version.sh patch    # bug fix or feature
./bump-version.sh minor    # architecture change (v0.x.0)

# After bump, verify and release
cargo check && cargo clippy && cargo test
./commit-release.sh "v0.x.y: description"
```

Version is synchronized across: `Cargo.toml`, `version.yaml`, all crate `Cargo.toml`s, agent configs, `instructions.md`, `workflow.md`, `restrictions.md`, `README.md`, `AGENTS.md`, and `.cursor/rules/*.mdc`.

## Key Files

| File | Purpose |
|------|---------|
| `Cargo.toml` | Workspace root, binary entry |
| `version.yaml` | Single source of truth for version |
| `SQL_REFERENCE.md` | Complete SQL syntax, clauses, functions |
| `elephant-session/ELEPHANT_SESSION.md` | Spark ↔ Elephant API mapping |
| `.codewhale/restrictions.md` | Architecture, execution, and role constraints |
| `.codewhale/workflow.md` | 5-stage development workflow (DM → dev → test → review → release) |
| `.codewhale/instructions.md` | Development conventions |

## Verification

After any code change:
1. `cargo check` — 0 errors
2. `cargo clippy` — no new warnings
3. `cargo test --workspace` — all pass
4. For new features: integration test in `tests/integration.rs` covering the CLI path (`elephant sql "..."`)
5. For operators: test through `ElephantSession` with real or mock `ExecutionContext`
