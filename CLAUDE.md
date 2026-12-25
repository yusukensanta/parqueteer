# CLAUDE.md

Instructions for Claude Code working in this repository. Read this before changing anything.

## What parqueteer is

A Scala 3 CLI (sbt, JDK 17 and 21) that reads, writes and inspects Parquet files on local storage, S3, GCS and Azure without Spark. It is not a query engine: no SQL, joins or aggregations.

## Commands

Tool versions come from `.tool-versions` (mise): sbt and JDK 21. CI runs `sbt test` on JDK 17 (install it separately if you need it) and `coverage test` on JDK 21. `make help` lists every target.

| Task | Command |
|---|---|
| Set up (tools and git hooks) | `make setup-dev` |
| Compile | `make compile` |
| Unit tests | `make test` (`sbt "testOnly *ClassName"` for one suite) |
| Format | `make fmt` |
| Lint (scalafmt check and scalafix, as CI) | `make lint` |
| Coverage | `make coverage` (build fails under 75% statements or 68% branches) |
| Run the CLI | `make run ARGS="--help"`, or `make stage` then `./target/universal/stage/bin/parqueteer` |
| S3 integration tests | see below |

S3 integration tests run against RustFS. `docker-compose.test.yml` uses the same image digest as CI's `s3-integration` job. Start it with `docker compose -f docker-compose.test.yml up -d` and wait until `curl -s -o /dev/null -w '%{http_code}' http://localhost:9000/` prints 200 or 403 (the image is distroless, so there is no healthcheck). Then run them with the same environment as CI:

```bash
AWS_ENDPOINT_URL=http://localhost:9000 AWS_ACCESS_KEY_ID=testkey AWS_SECRET_ACCESS_KEY=testsecret AWS_REGION=us-east-1 \
  sbt "testOnly *S3IntegrationTest *CloudCredentialManagerTest"
```

Without `AWS_ENDPOINT_URL` every S3 test is canceled and sbt still exits 0, so check that the summary shows tests succeeded, not canceled (a few stay canceled even with RustFS up; that is expected). Stop it afterwards with `docker compose -f docker-compose.test.yml down`.

`.sbtopts` turns on sbt task timings, which flood the output: pass `-Dsbt.task.timings=false` or filter for `Tests:`/`FAILED`.

`AzureIntegrationTest` needs a real ADLS Gen2 account and runs only in `azure-e2e.yml`; do not expect it to run locally.

## Layout

Sources are under `src/main/scala/io/github/yusukensanta/parqueteer/`, tests mirror them under `src/test/`.

- `cli/`: argument parsing, commands and output. `ArgumentParser.scala` is the one place flags and subcommands are declared (scopt); `CliSpec` reads them as data, and `--help` and shell completions are rendered from it.
- `config/`: config file loading.
- `core/`: `models`, `parsers`, `filters`, `formatters`, `repositories` (file and cloud I/O), `services`, `cloud` (credentials), `util`.
- `src/main/scala/scopt/`: a single introspection helper that must live in scopt's package; `CliSpecTest` pins what it returns.
- `src/main/scala/com/github/mjakubowski84/parquet4s/`: a bridge to parquet4s's `protected[parquet4s]` filter conversion, used by every filtered read.
- `src/test/.../fuzz/` and `.clusterfuzzlite/`: fuzz targets run on PRs by `cflite_pr.yml`.

## Rules

1. `core` never references `cli`, and `core.util` imports no other parqueteer package. CI checks both with grep.
2. Scala 3 indentation syntax everywhere; run `make fmt` rather than formatting by hand. The compiler runs with `-Werror`, so an unused import fails the build.
   `inline` is a soft keyword in Scala 3: don't use it as a name.
3. Every behaviour change ships with tests (ScalaTest; ScalaCheck for properties).
4. `.gitignore` ignores `*.md` except a listed few: a new tracked doc needs its own `!path` entry.
5. parqueteer never overwrites an output: a write path refuses an existing output before writing (`OutputExists`, exit 8), through `StreamWriteSupport.refuseExistingOutput` or an equivalent check, and a failed write deletes its partial output. New outputs are committed or discarded through `OutputCommit`, which never deletes a file that may be another writer's: after a failed upload to S3 or GCS the path is left alone.
6. Strings from a file's footer (column names, `created_by`, key-value metadata, statistics) pass through `CellValue.sanitizeTerminal` or `sanitizeInline` before they reach a terminal. Log only through `SafeLogger` (or `Warnings.emit`), which sanitizes the message; `ParqueteerError.userMessage` is sanitized too.
7. Change only what the issue or request asks; open a follow-up issue instead of widening a PR.

## Workflow

1. Branch from `main` in a worktree under `.worktrees/<name>` (ignored by git).
2. Write the failing test first, then implement.
3. Before pushing: `make lint`, `make test`, and the S3 integration tests when `core/cloud` or `core/repositories` changed.
4. Commit with Conventional Commits (`feat:`, `fix:`, `docs:`, `test:`, `refactor:`, `chore:`, `ci:`); the PR title uses the same format. Sign every commit: `main` requires signed commits, and a PR with an unsigned commit cannot be merged.
5. Merge the PR yourself. In this repo the maintainer has given standing permission ("explicitly asked", for the merge rule in their global instructions) for Claude to branch, commit, push, open a PR and merge it without asking. This covers only PRs Claude opened. Merge only when all of these hold for the current head commit:
   - the required checks (`Build & Test (Java 17)`, `Build & Test (Java 21)`, `S3 Integration Tests (RustFS)`) have finished green: wait with `gh pr checks <n> --required --watch`. Never merge on red or pending, and never with `--admin`.
   - no other check (ClusterFuzzLite, security scans) has failed: `gh pr checks <n>`.
   - a fresh-context review of the diff found nothing left to fix. Any push after the review or the checks means doing both again.

   Then, from the main checkout (not the worktree): remove the worktree, run `gh pr merge <n> --squash --delete-branch --match-head-commit <sha>`, and `git pull --ff-only` on `main`.

   Never merge Scala Steward (`update/...`) or Dependabot PRs; leave those to the maintainer.
6. Never push tags: a `v*` tag publishes a release (`release.yml`). Releasing is the maintainer's call.
