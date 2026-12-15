# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

> **Note:** Entries below are curated, user-facing highlights. Patch releases up to
> v0.10.195 are rolled into the section of their minor version (0.10.x had more than
> 190 of them); later releases get their own section. Every tagged release also gets
> auto-generated GitHub release notes from commit history; see
> [releases](https://github.com/yusukensanta/parqueteer/releases) for the full list.

## [Unreleased]

## [0.10.196] - 2026-12-16

Changes since v0.10.195.

### Added
- `--filter` takes `>`, `>=`, `<`, `<=` and `BETWEEN` on string, DATE and TIMESTAMP columns with double-quoted literals (ISO-8601 for dates and timestamps; a timestamp without an offset is read as UTC), and still skips row groups by statistics (#637)
- `--filter` takes `LIKE` and `NOT LIKE` on string columns (`%`, `_`, optional `ESCAPE`), case-sensitive; NULL matches neither (#640)
- `convert` writes parquet → CSV/JSON/NDJSON output directly to `s3://`, `gs://` and `abfss://` URIs; an existing object is refused (exit 8) and a failed write is cleaned up (#638)
- `write`/`convert` write JSON/NDJSON objects as STRUCT and arrays as LIST columns (standard 3-level layout), nested to any depth; `--schema` contracts, `convert` (parquet → parquet) and `merge` accept STRUCT/LIST columns (#639)

### Changed
- `read --parallel` stays parallel when `--filter` is set instead of falling back to a sequential read (#642)
- The error for `IS NULL` on a group column now suggests testing a leaf instead (e.g. `addr.city IS NULL`); a row whose whole struct is null matches `addr.city IS NULL` (#641)
- JSON objects and arrays in input are no longer written as JSON text in a STRING column, unless a column mixes them with scalars (#639)
- `read` returns STRUCT columns and LIST columns (standard and legacy layouts) as nested JSON objects and arrays instead of `null`, the first element or a `[a, b]` string; a repeated field nested in a group reads as an array of all its values, the same with or without `--parallel` (#639)
- `read` without `--parallel` now decodes columns the way `--parallel` does: a FIXED_LEN_BYTE_ARRAY column other than DECIMAL (UUID, FLOAT16, hashes) is bytes instead of garbled text, and a MAP column is `null` (with a warning) instead of its internal `MapParquetRecord(...)` text (#639)
- Config files may omit fields and whole sections (#629)

### Fixed
- `read --parallel`, with or without `--filter`, returned the first row group repeated instead of the file's rows on any file with more than one row group (#642)
- `config --validate` exits non-zero on an unparsable config file (#635)
- Pipelined cloud fetch workers surface their exceptions instead of hanging (#630)
- Never overwrite an existing output, and delete the partial output of a failed write; every write path now refuses an existing output with exit 8 (`write` from JSON used to exit 1) (#631)
- Terminal control codes in column names and footer metadata are stripped from text output (#632)
- CSV rows with a single column whose value is a quoted empty string are kept (#633)

## [0.10.0] - 2026-05-23

Covers v0.10.0 through v0.10.195 (latest: 2026-11-18).

### Added
- LTSV input and output (#257)
- `metadata` subcommand for full footer metadata, with `--extended` (encoding stats, size statistics, index regions) and `--index` / `--pages` for page-level detail
- `count` subcommand for footer-only row counting
- `info --verbose` for a per-row-group breakdown; richer `info` and `schema` output (logical types, null %, per-column encoding, physical type, LIST/MAP annotations, schema tree)
- Glob patterns in `read`, `write`, `convert`, `merge`, `info`, `schema`, `stats`, `count` and `validate`, with `--schema-mode` on `read`, `write` and `convert` to control how differing schemas are handled
- `--file-parallelism` to bound concurrent cloud file fetches (`read`, `merge`, convert with several inputs)
- `write --schema` to write with a schema contract instead of inference
- `validate --expect-schema` to check a file against a schema contract, and footer-statistics data-quality checks with `--assert`
- `--page-size` and `--no-dictionary` on `write`, `convert` and `merge`
- `--dry-run` for `merge`, a streaming progress indicator and merge shell completions (#449)
- Azure authentication through the `az login` session
- Subcommand-specific `--help` output
- Reproducible release archives with a tamper-evident supply chain (attestations)

### Changed
- Writing and converting NDJSON, LTSV and CSV streams instead of materializing the whole input; CSV reads stream too
- Parquet to Parquet conversion streams
- Footer reads skip the Hadoop FileSystem for local files, and cloud footers are cached to avoid repeated opens
- Packaged launch scripts use AppCDS for faster start-up
- CSV output uses CRLF line endings per RFC 4180
- `defaultRegion` in the config is optional instead of defaulting to `us-east-1`
- Option flags given before positional arguments are applied

### Fixed
- DECIMAL columns are written as native Parquet DECIMAL (INT32/INT64/FIXED_LEN_BYTE_ARRAY) instead of lossy DOUBLE or BINARY
- Reading INT96 timestamps, LIST of primitives, unannotated FIXED_LEN_BYTE_ARRAY and nested groups no longer yields nulls or missing fields; sequential and parallel read paths agree
- Numeric coercion and precision-loss warnings when writing to an INT64, FLOAT, DOUBLE or DECIMAL schema; large integers keep their precision
- TIMESTAMP_NANOS and TIMESTAMP_MICROS handling, and date/timestamp overflow guards
- Filter fixes: IS NULL / IS NOT NULL on non-string columns, BETWEEN bounds, IN with booleans, negative literals, unknown characters, and bounded parenthesis nesting (no stack overflow); filter parse errors exit with code 7
- Merge no longer loses data when the output file already exists, preserves logical-type annotations, and cleans up on error
- Stats use correct min/max for binary and decimal columns; NaN statistics handled
- Table alignment for CJK and wide characters; Markdown cell escaping; `NO_COLOR` handling
- UTF-8 is used for stdin, files, config, stdout and stderr
- GCS: `gs://` I/O error under Hadoop 3.5 fixed, noisy connector logging silenced; S3 and Azure credential handling (SSO session tokens, lazy providers, Azure auth type per account, abfs/wasb URIs); noisy S3 and Azure log output silenced
- Fixed a few resource leaks (open streams, executors) and a parallel-read timeout that could wait forever

### Security
- Credentials (including SSE-C keys, `X-Amz` values and stack frames in verbose output) are redacted from error output, logs and config output
- CSV formula injection guard on read and streaming output paths, preserving negative numbers
- Upgraded dependencies to clear CVEs (Netty, Jackson, AWS SDK, Azure Blob, nimbus-jose-jwt, OpenTelemetry, Guava) and fixed an S3 SSL downgrade
- Trivy and OpenSSF Scorecard scanning added to CI

## [0.9.1] - 2026-05-21

### Added
- `validate --deep`; the default now spot-checks the first, middle and last row groups (#254)
- NDJSON input for `write` via `--input-format ndjson` (#193) and NDJSON output for `convert` (#240)
- `AppConfig` wires the S3 region and profile and `output.maxRows` defaults (#244)

### Changed
- Homebrew distribution uses the universal tgz; both .tgz and .zip downloads are documented
- Table output guards against out-of-memory on large tables (#253)
- Metadata is read with a single file open and Hadoop configuration is cached per location (#241, #237)

### Fixed
- Double and Float values render at full precision, consistently between streaming and batch table output (#188, #236)
- CJK and full-width characters pad correctly in pretty output (#189, #195)
- NaN and Infinity encode as strings in JSON instead of null (#243)
- Stats use numeric ordering for min/max across row groups (#181)
- RFC 4180 compliance for CSV (mid-field quotes, all-empty rows, trailing comma) (#140)
- Schema inference scans all rows for type widening (#139)
- `--profile` and `--region` reach the S3 credential manager (#183)
- `--filter` with `--parallel` warns, and respects `--quiet` (#184, #242)
- `PARQUETEER_MAX_ROWS` applies to `convert` (#200)
- Unknown format, compression and schema-mode values fail with an error instead of being ignored (#137)
- Single-slash URL typos such as `s3:/bucket` get a helpful error (#199)
- Nested struct schema comparison in merge and IS NULL on non-string columns (#186, #185)
- Fractional and overflowing sizes are handled by the size parser (#192)
- Merge error propagation (#233)
- `brew install` puts parqueteer on the PATH

### Security
- Credential redaction covers URL-form credentials and verbose error output (#202, #144)

## [0.8.0] - 2026-05-20

### Added
- Date, timestamp and decimal types inferred from CSV and JSON string values (#106)
- `--version` shows the Scala and Java versions (#109)
- Homebrew distribution

### Fixed
- CLI UX: schema namespace, `--limit`, multi-byte display and decimal rendering (#105)
- `--color` flag handling, O(N^2) merge, double filter parsing and GC pressure (#107)

## [0.7.0] - 2026-05-19

### Fixed
- Production-readiness fixes for P1 and P2 issues (#103)

## [0.6.0] - 2026-05-19

### Added
- AWS SSO and saml2aws authentication for S3 (#99)

### Fixed
- Cloud paths use the `s3a://` scheme with a URI-aware FileSystem (#100)

## [0.5.0] - 2026-05-17

### Added
- `stats` command for column-level statistics (#70)
- `merge` command to combine multiple Parquet files (#71)
- `--dry-run` for `write` and `convert` (#69)
- Streaming mode for large file reads (#67) and row group parallel processing (#66)
- Benchmarking scaffold (#65)

### Changed
- `info` takes positive flags instead of `--no-schema` / `--no-metadata` (#68)
- Column projection is pushed down to the Parquet I/O layer (#63)

### Fixed
- snake_case YAML config keys are normalised to camelCase (#74)
- Quality-check bugs across `info`, `validate`, `convert`, `write`, `merge`, `read` and `filter` (#76, #77)
- Hadoop and Parquet WARN noise is suppressed (#98)

## [0.4.1] - 2026-05-16

### Added
- Shell completion scripts for bash, zsh, and fish via `parqueteer completions <shell>` (#45)
  - Covers all commands, subcommands, `--format`, `--compression`, and nested subcommands
  - Install: `eval "$(parqueteer completions bash)"` or persist to shell completion dir

## [0.4.0] - 2026-05-16

### Added
- `parqueteer schema diff <file1> <file2>` command to compare Parquet schemas (#14)
  - Reports added (+), removed (-), changed (~), and unchanged (=) columns
  - Supports `--format table|json` output
  - Exit code 0 = identical schemas, 1 = schemas differ (CI-scriptable)

## [0.3.0] - 2026-05-16

### Added
- Advanced filter operators in `--filter` expressions (#15)
  - `BETWEEN`: `age BETWEEN 18 AND 65`
  - `IN`: `status IN ('active', 'pending')`
  - `IS NULL` / `IS NOT NULL`: `deleted_at IS NULL`
  - Nested column paths: `address.city = 'Tokyo'`

## [0.2.2] - 2026-05-16

### Added
- `--quiet` / `-q` global flag to suppress non-error output (#43)
- `--color <auto|always|never>` global flag for color output control (#44)
- `markdown` and `ndjson` output formats for `read` and `info` commands (#16)
- Environment variable support: `PARQUETEER_DEFAULT_FORMAT`, `PARQUETEER_COLOR`, `PARQUETEER_VERBOSE`, `PARQUETEER_MAX_ROWS` (#46, #17)
- Layered config precedence: CLI flags > env vars > config file > defaults
- Stdin read support: use `-` as input path in `write` and `convert` commands
- Sealed `ParqueteerError` ADT with typed error variants and per-error exit codes (#7)
  - `InvalidFormat`, `FilterParseError`, `IOError`, `UnsupportedOperation`

### Fixed
- Filter parser silently returned wrong results when numeric comparison produced type mismatch
- JSON Long values lost precision for integers > 2^53 (now encoded as JSON integers not floats)
- Filter parse errors now propagate as typed errors instead of falling back to no-filter silently

## [0.2.1] - 2026-05-14

### Fixed
- Removed unsupported `tsv` from `--input-format` validator in `write` command

### Changed
- Extracted `SizeParser` utility, removing duplicate `parseSize` logic
- Extracted `DefaultRowGroupSize` constant
- Centralized `Any → Json` encoding in `JsonEncoder` utility
- Promoted `extractColumns` to `OutputFormatter` trait, removing duplicates

## [0.2.0] - 2026-05-14

### Added
- Comprehensive test suite with 84 tests across multiple modules:
  - FilterParser: 18 tests
  - TableFormatter: 21 tests
  - JSONFormatter: 12 tests
  - CSVFormatter: 9 tests
  - ParquetService: 24 tests
- CSV/JSON to Parquet conversion support in `convertFile`
- RFC 4180 quoted-field support in CSV reader
- Version string auto-generation via sbt-buildinfo from git tags
- `Using.resource` for improved resource management

### Fixed
- Long.toInt truncation in FilterParser that caused silent wrong results for values > Int.MaxValue
- WriteCommand constructor argument swap in ArgumentParser (output path was silently lost)
- Duplicate `-v` flag in validate subcommand
- Removed unnecessary println calls to stdout in repository and cloud layers
- CSV/JSON → Parquet conversion now works correctly
- Build configuration issues (dead javaOptions, unnecessary Scala 2 language flags)

### Changed
- **BREAKING**: `write` command now takes `<INPUT> <OUTPUT>` positional args instead of `<OUTPUT> --input <INPUT>`
- Sealed traits converted to Scala 3 enums (`OutputFormat`, `CompressionType`, `CredentialError`)
- Implicit vals migrated to Scala 3 `given` instances

### Removed
- Dead code (`convertValue` in FilterParser, duplicate `PerformanceConfig`/`LoggingConfig`)
- Scala 2 `-language:higherKinds` flag

## [0.1.5] - 2025-10-25

### Added
- Homebrew formula automation improvements

## [0.1.4] - 2025-10-25

### Fixed
- Maven Central publish now only pushes when tag is committed
- Homebrew formula CI workflow

## [0.1.3] - 2025-10-25

### Added
- CODEOWNERS for Homebrew Formula

### Changed
- Further dependency minimization efforts

### Fixed
- CI workflow issues

## [0.1.2] - 2025-10-25

### Changed
- Reduced dependency footprint (smaller assembly JAR)

## [0.1.1] - 2025-10-24

### Added
- sbt support in release workflow

### Fixed
- Version management issues

## [0.1.0] - 2025-10-24

### Added
- Initial project structure and core functionality
- Hierarchical help system for CLI commands
- Assembly build optimization for executable JAR
- GitHub release workflow automation
- Base implementation of Parquet file operations
- Command-line interface with subcommands

[Unreleased]: https://github.com/yusukensanta/parqueteer/compare/v0.10.196...HEAD
[0.10.196]: https://github.com/yusukensanta/parqueteer/compare/v0.10.195...v0.10.196
[0.10.0]: https://github.com/yusukensanta/parqueteer/compare/v0.9.7...v0.10.195
[0.9.1]: https://github.com/yusukensanta/parqueteer/compare/v0.8.3...v0.9.7
[0.8.0]: https://github.com/yusukensanta/parqueteer/compare/v0.7.1...v0.8.3
[0.7.0]: https://github.com/yusukensanta/parqueteer/compare/v0.6.2...v0.7.1
[0.6.0]: https://github.com/yusukensanta/parqueteer/compare/v0.5.8...v0.6.2
[0.5.0]: https://github.com/yusukensanta/parqueteer/compare/v0.4.1...v0.5.8
[0.4.1]: https://github.com/yusukensanta/parqueteer/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/yusukensanta/parqueteer/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/yusukensanta/parqueteer/compare/v0.2.2...v0.3.0
[0.2.2]: https://github.com/yusukensanta/parqueteer/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/yusukensanta/parqueteer/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/yusukensanta/parqueteer/compare/v0.1.5...v0.2.0
[0.1.5]: https://github.com/yusukensanta/parqueteer/compare/v0.1.4...v0.1.5
[0.1.4]: https://github.com/yusukensanta/parqueteer/compare/v0.1.3...v0.1.4
[0.1.3]: https://github.com/yusukensanta/parqueteer/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/yusukensanta/parqueteer/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/yusukensanta/parqueteer/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/yusukensanta/parqueteer/releases/tag/v0.1.0
