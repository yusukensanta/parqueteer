<p align="center">

<!-- portfolio-badge -->
[![Portfolio Docs](https://img.shields.io/badge/docs-yusukensanta.github.io-blue?style=flat-square)](https://yusukensanta.github.io/projects/parqueteer/)
<!-- portfolio-badge -->
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo/parqueteer-wordmark-dark.svg" />
    <img src="assets/logo/parqueteer-wordmark.svg" alt="parqueteer" height="72" />
  </picture>
</p>

<p align="center"><strong>Read, write, and inspect Parquet files on local storage, S3, GCS, and Azure — no Spark required.</strong></p>

[![CI](https://github.com/yusukensanta/parqueteer/actions/workflows/ci.yml/badge.svg)](https://github.com/yusukensanta/parqueteer/actions/workflows/ci.yml)
[![Latest Release](https://img.shields.io/github/v/release/yusukensanta/parqueteer)](https://github.com/yusukensanta/parqueteer/releases/latest)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

Not a query engine — no SQL, joins, or aggregations; use [DuckDB](https://duckdb.org/) for that. parqueteer covers the file-level work around it: schema checks, format conversion, and cloud I/O, scriptable for CI.

---

## Features

- 🚀 **No cluster required** - single JVM process, no Spark setup
- ☁️ **Cloud storage** - S3, GCS, and Azure out of the box
- 📊 **Multiple output formats** - table, JSON, CSV, Markdown, NDJSON, LTSV
- 🔍 **Filtering** - SQL-like expressions with BETWEEN, IN, IS NULL, LIKE, nested columns
- 🛠️ **Format conversion** - CSV/JSON ↔ Parquet
- 🔎 **Glob patterns** - match multiple files with `*`, `?`, `[]`, `{}` on local paths and S3, GCS, and Azure
- 🔀 **Schema diff** - compare schemas of two Parquet files
- 🐚 **Shell completions** - bash, zsh, and fish

---

## Project Scope

Parqueteer is a **Parquet lifecycle tool for pipelines** — the gap between basic inspection CLIs and full query engines.

**In scope:**
- Schema operations: `schema`, `schema diff`, `validate`, `info` — designed to wire into CI/CD and data quality gates
- Cloud-native Parquet I/O: read, write, merge across local, S3, GCS, and Azure
- Format conversion: JSON/CSV ↔ Parquet with compression control
- Operational inspection: `stats`, `metadata` (key-value pairs, row groups, per-column chunk details) — quick answers without a query engine

**Out of scope:**
- **SQL analytics, joins, aggregations** — use [DuckDB](https://duckdb.org/) for ad-hoc queries
- **General data exploration** — for quick local inspection, [pqrs](https://github.com/manojkarthick/pqrs) or [parquet-cli](https://github.com/apache/parquet-java/tree/master/parquet-cli) are lighter
- **Streaming/batch processing** — use Spark or Flink
- **Schema inference from Avro, ORC, Arrow** — out of format scope
- **Interactive/REPL mode** — parqueteer is a scriptable CLI, not an interactive shell

Feature requests outside this scope will be closed. When in doubt, open a discussion first.

---

## Quick Start

### Read Parquet Files

```bash
# Display as table (default)
parqueteer read data.parquet

# Select specific columns (I/O-level projection — only reads requested column chunks)
parqueteer read data.parquet --columns "id,name,email"

# Limit rows
parqueteer read data.parquet --limit 100

# Filter expressions
parqueteer read data.parquet --filter "age > 25"
parqueteer read data.parquet --filter "status IN ('active', 'pending')"
parqueteer read data.parquet --filter "score BETWEEN 80 AND 100"
parqueteer read data.parquet --filter "deleted_at IS NULL"
parqueteer read data.parquet --filter "address.city = 'Tokyo'"  # nested column
parqueteer read data.parquet --filter "name = 'O''Brien'"  # in single quotes, '' is a quote and a backslash is literal
parqueteer read data.parquet --filter 'event_date >= "2026-01-01"'  # DATE/TIMESTAMP columns take ISO-8601
parqueteer read data.parquet --filter 'ts BETWEEN "2026-01-01T00:00:00Z" AND "2026-02-01T00:00:00Z"'
parqueteer read data.parquet --filter 'path LIKE "logs/2026/%"'  # % any run, _ one character; case-sensitive
parqueteer read data.parquet --filter 'code NOT LIKE "A__-%"'    # NULL matches neither LIKE nor NOT LIKE
parqueteer read data.parquet --filter 'label LIKE "100!%%" ESCAPE "!"'  # ESCAPE makes !% and !_ literal
# Strings take single or double quotes; double quotes allow the escapes \" \\ \t \n \r
# Numbers compare by value with INT, FLOAT, DOUBLE and DECIMAL columns; write score > 90.5 without quotes
# A column the filter names must exist in every file read, or the read fails with exit 7
# ("column 'x' not found in schema"). With --schema-mode union, a file without it stops the read.

# Output formats: table (default), json, csv, pretty, markdown, ndjson, ltsv
parqueteer read data.parquet --format json
parqueteer read data.parquet --format csv
parqueteer read data.parquet --format ndjson
parqueteer read data.parquet --format ltsv

# Streaming output (low memory; disables table formatting)
parqueteer read data.parquet --stream --format ndjson

# Parallel row-group reads (speeds up large files)
parqueteer read data.parquet --parallel 4

# Combine flags
parqueteer read data.parquet --columns "id,name" --filter "age > 25" --limit 50 --format csv

# From cloud storage
parqueteer read s3://bucket/data.parquet
parqueteer read gs://bucket/data.parquet
parqueteer read abfss://container@account.dfs.core.windows.net/data.parquet

# Glob patterns match multiple files (also supported by write, convert, merge,
# info, schema, stats, metadata, count, and validate). The Parquet summary files
# _metadata and _common_metadata are skipped unless named without a glob.
parqueteer read "s3://bucket/2026-*.parquet"

# Fetch up to N matched files concurrently from cloud storage (default: 4).
# Applies to info, validate, stats, metadata, count, schema, merge, and convert — bounds
# concurrent connections and in-flight memory instead of opening every match
# at once. For merge/convert, files are fetched ahead of the single output
# writer rather than all at once, so output order is unaffected. For read, it
# applies to the schema check before the first row; rows are read one file at a time.
parqueteer info "s3://bucket/2026-*.parquet" --file-parallelism 8
parqueteer merge "s3://bucket/2026-*.parquet" merged.parquet --file-parallelism 8
```

### File Information

```bash
parqueteer info data.parquet

# JSON output (for scripting)
parqueteer info data.parquet --format json

# Verbose: include column-level encoding and compression details
parqueteer info data.parquet --verbose
```

### Write Parquet Files

```bash
# JSON to Parquet
parqueteer write data.json output.parquet

# CSV to Parquet
parqueteer write data.csv output.parquet --input-format csv

# NDJSON / LTSV to Parquet
parqueteer write data.ndjson output.parquet --input-format ndjson
parqueteer write data.ltsv output.parquet --input-format ltsv

# With compression (uncompressed, snappy, gzip, lzo, brotli, lz4, zstd)
parqueteer write data.csv output.parquet --input-format csv --compression zstd

# Writer tuning (also on convert and merge): smaller pages, no dictionary encoding
parqueteer write data.json output.parquet --page-size 64KB --no-dictionary

# Dry-run (also on convert and merge): check the command without writing anything (see below)
parqueteer write data.json output.parquet --dry-run

# Explicit schema instead of inference (same contract format as validate --expect-schema)
parqueteer write events.ndjson out.parquet --input-format ndjson --schema contracts/events.schema.json

# From stdin
cat data.json | parqueteer write - output.parquet
```

A dry run checks the format pair, the inputs, the `--schema` contract and that
the output does not exist, and exits with the error it finds. It does not
guarantee that the real run succeeds: CSV, NDJSON and LTSV files are read only up
to their first row, parquet inputs are not read in full, and nothing is encoded
or written, so later rows, damaged data, codec and page size settings, and
problems creating the output can still make the real run fail.

#### Nested JSON (STRUCT and LIST)

JSON and NDJSON objects become STRUCT columns and arrays become LIST columns,
nested to any depth (a list of structs, a struct holding a list, a list of
lists). Lists use the standard 3-level Parquet LIST layout, which Spark, DuckDB,
Arrow and parquet-java read. `read --format json` prints them back as the same
objects and arrays:

```bash
echo '{"id":1,"address":{"city":"Tokyo"},"tags":["a","b"]}' > in.ndjson
parqueteer write in.ndjson out.parquet --input-format ndjson
parqueteer read out.parquet --format json   # [{"id":1,"address":{"city":"Tokyo"},"tags":["a","b"]}]
```

Types are inferred per struct field and list element the same way as for flat
columns, across all rows: a struct's fields are the union of the keys seen, and
numbers widen (`[1, 2.5]` is `LIST<DOUBLE>`). A field or element seen only as
`null`, or a list seen only empty, is `STRING`, like a null-only column. A
column that mixes an object or array with a scalar (or an object with an
array) falls back to `STRING` with a warning, and its objects and arrays are
written as their JSON text; so does a column only ever seen as `{}` (Parquet has
no empty groups). Nested fields and list elements are always written as
optional. Objects and arrays may nest at most 64 levels deep. CSV and LTSV stay
flat, and MAP columns can't be written.

In a schema (`--schema` contract, `merge`, `convert`) a nested column's
`dataType` is `STRUCT<name:TYPE,...>` or `LIST<TYPE>`, e.g.
`STRUCT<city:STRING,tags:LIST<STRING>>` (a field name containing `,:<>` or a
backtick is written in backticks).

### Convert Files

```bash
# CSV to Parquet
parqueteer convert data.csv data.parquet --compression snappy

# Parquet to JSON
parqueteer convert data.parquet data.json

# Parquet to CSV
parqueteer convert data.parquet data.csv

# Text output can go straight to cloud storage (refused if the object exists)
parqueteer convert s3://bucket/data.parquet s3://bucket/exports/data.csv
```

### Inspect Schema

```bash
# Show column names, types, nullability, compression
parqueteer schema data.parquet

# JSON output (for scripting)
parqueteer schema data.parquet --format json

# Physical type and the full logical type annotation with its parameters
# (e.g. TIMESTAMP(unit=MICROS, isAdjustedToUTC=true), INTEGER(bitWidth=16, isSigned=false))
parqueteer schema data.parquet --detail
```

`schema --format json` always carries `physicalType`, `typeLength`, a structured
`logicalType` (`{"type": "TIMESTAMP", "unit": "MICROS", "isAdjustedToUTC": true}`),
the legacy `convertedType`, the definition/repetition levels, the field id and
`groups` (the groups above the column, with their LIST/MAP annotations) next to
the compact `dataType`, which is unchanged so existing schema contracts keep
working.

**`schema` vs `metadata`:** `schema` describes what the data looks like (one row
per column: names, types, nullability, nesting; contracts and `schema diff`).
`metadata` describes how the file is stored (footer, key-value pairs, row groups,
column chunks, encodings, statistics, indexes). `schema --detail` is the reference
for column types; `metadata` carries the same per-column facts only as context.

### Column Statistics

```bash
# Show per-column null count, min, max (reads from file footer — no data scan)
parqueteer stats data.parquet

# JSON output (for scripting)
parqueteer stats data.parquet --format json

# From cloud storage
parqueteer stats s3://bucket/data.parquet
```

### Full Footer Metadata

```bash
# Everything the footer says: file info, key-value pairs, message schema,
# per-column schema details, and per-row-group column chunk details
# (codec, encodings, sizes, null count, min/max, dictionary/bloom/index presence).
# No data scan.
parqueteer metadata data.parquet

# JSON output keeps full key-value values (the table view shortens long ones)
parqueteer metadata data.parquet --format json

# Also the rarely needed footer fields: page counts per encoding, size statistics,
# distinct count, min/max exactness, bloom filter / column index / offset index
# regions, sorting columns, column orders, encryption algorithm
parqueteer metadata data.parquet --extended

# Page-level detail (reads past the footer, decodes no data): per-page column
# index / offset index (null pages, null counts, min/max, offsets, first row),
# and every page header (type, sizes, value count, encoding). Limit with --columns.
parqueteer metadata data.parquet --index --columns id
parqueteer metadata data.parquet --pages --format json
```

### Compare Schemas

```bash
# Table output (default)
parqueteer schema diff old.parquet new.parquet

# JSON output (for CI scripting)
parqueteer schema diff old.parquet new.parquet --format json

# Exit code 0 = identical, 1 = schemas differ
# Output symbols: + added, - removed, ~ changed, = unchanged
```

### Validate Files

```bash
parqueteer validate data.parquet

# Verbose: show all checks performed
parqueteer validate data.parquet --verbose

# Deep: also verify row-level data integrity (slower)
parqueteer validate data.parquet --deep
```

#### Schema contracts (CI gate)

Check a file's schema against an expected schema kept in git. The contract is
exactly what `schema --format json` prints, so generate it once from a known-good
file and commit it:

```bash
parqueteer schema good.parquet --format json > contracts/events.schema.json

# In CI: integrity checks + exact schema match (column names, types, nullability)
parqueteer validate 's3://bucket/events/dt=2026-10-03/*.parquet' \
  --expect-schema contracts/events.schema.json
```

On a mismatch it prints the same `+`/`-`/`~` diff as `schema diff` (contract →
file) and exits `4` (single file) or `1` (any file of a glob failed). Only each
column's `name`, `dataType` and `optional` are compared; encodings and row counts
in the contract are ignored.

The same contract can drive the *writer*: `write --schema` (and `convert --schema`
for json/ndjson/csv/ltsv → parquet) uses its column names, types and nullability
instead of inferring them from the input, so every daily file gets an identical
schema even when a day's data happens to contain only integers in a DECIMAL
column or no values at all in an optional one:

```bash
parqueteer write events.ndjson out.parquet --input-format ndjson \
  --schema contracts/events.schema.json
```

Values are converted to the declared type where that is well-defined (integers →
DECIMAL/DOUBLE, in-range INT64 → INT32, ISO text → DATE/TIMESTAMP, numeric or
`true`/`false` text → number/boolean). A row with a column the contract lacks, a
missing value for a non-optional column, or a value that can't be converted fails
the write with exit `2` and no output file is left behind. Inference is skipped,
so the input is read once instead of twice.

A contract taken from a file with STRUCT/LIST columns lists them as their leaf
columns (`address.city`, `tags.list.element`) with the `groups` above each;
`--schema` folds those back into the nested columns, so `schema --format json`
of a nested file reproduces its schema. A hand-written contract can instead give
the nested column itself, e.g. `{"name": "address", "dataType":
"STRUCT<city:STRING>", "optional": true}`. `--expect-schema` always compares
leaf columns.

#### Data-quality checks (no data scan)

`--assert` checks values from the file footer's statistics, so it costs about
the same as `stats` even on large files in S3. Repeat it for several checks;
every check is reported and the command exits `1` if any fails.

```bash
parqueteer validate events.parquet \
  --assert 'rows > 0' \
  --assert 'user_id.nulls == 0' \
  --assert 'amount.min >= 0' \
  --assert 'event_date.max <= "2026-12-31"'
# ✓ assert rows > 0 (actual 1000)
# ✗ assert amount.min >= 0 (actual -3.0)
```

- Subjects: `rows`, `row_groups`, `<column>.nulls`, `<column>.min`, `<column>.max`
  (nested columns work: `address.city.nulls`)
- Operators: `==` `!=` `<` `<=` `>` `>=`
- Numbers compare numerically; a `"quoted"` value compares as text, which orders
  ISO dates and timestamps correctly
- A statistic the file doesn't record fails the check: a gate never passes on
  missing evidence

### Configuration

```bash
# Show effective configuration (CLI flags and environment variables)
parqueteer config

# Check the config file: warns about unknown keys and settings that are not
# applied yet, and exits 1 if the file can't be parsed
parqueteer config --validate
```

The config file (`~/.parqueteer/config.yaml`) only needs the settings you want
to change; omitted fields and sections keep their defaults:

```yaml
output:
  max_rows: 1000   # default --limit for read and convert
```

> **Note:** Only `output.max_rows` and `cloud.s3.{profile, default_region, endpoint_url}` are applied at runtime so far (CLI flags still take precedence); the other settings are parsed and validated but not yet applied. Use environment variables below to control defaults.

### Shell Completions

```bash
# bash
eval "$(parqueteer completions bash)"
# or persist:
parqueteer completions bash > /etc/bash_completion.d/parqueteer

# zsh
parqueteer completions zsh > ~/.zfunc/_parqueteer

# fish
parqueteer completions fish > ~/.config/fish/completions/parqueteer.fish
```

---

## Global Flags

These flags work with every command:

```bash
parqueteer --verbose read data.parquet    # -v: show stack traces on error
parqueteer --quiet read data.parquet      # -q: suppress non-error output
parqueteer --color=never read data.parquet  # color: auto (default), always, never
```

---

## Environment Variables

```bash
# Set default output format (table, json, csv, pretty, markdown, ndjson, ltsv)
export PARQUETEER_DEFAULT_FORMAT=json

# Color output control (auto, always, never). NO_COLOR is also respected.
export PARQUETEER_COLOR=never

# Enable verbose mode
export PARQUETEER_VERBOSE=true

# Default row limit for read (same as --limit)
export PARQUETEER_MAX_ROWS=1000

# Path to config file (default: ~/.parqueteer/config.yaml)
export PARQUETEER_CONFIG=/path/to/config.yaml

# Write to an S3-compatible store that rejects conditional writes (default: true)
export PARQUETEER_S3_CONDITIONAL_CREATE=false
```

parqueteer uploads to S3 with `If-None-Match`, so the store itself refuses to
replace an object that another writer created while the upload was running. Some
S3-compatible stores reject that header (HTTP 501) and the write fails. Set
`PARQUETEER_S3_CONDITIONAL_CREATE=false` only for those: parqueteer then checks
for an existing object just before it starts to write, and **an object that
another writer creates at the same path after that check is replaced without an
error**.

**Precedence**: CLI flags > environment variables > defaults

---

## Exit Codes

Every failure maps to a stable exit code, so scripts and CI jobs can branch on
*why* a command failed instead of parsing messages.

| Code | Meaning | Typical cause |
|------|---------|---------------|
| `0` | Success | Also: `schema diff` found identical schemas; `validate` found no issues |
| `1` | Failure / check failed | I/O error; `validate` found issues or an `--assert` check failed; `schema diff` found differences; files in a multi-file (glob) command failed for different reasons; output stream broken |
| `2` | Usage or parse error | Invalid flags or arguments; malformed input data (CSV/JSON/NDJSON/LTSV) |
| `3` | Not found | Input file does not exist; glob pattern matched no files |
| `4` | Schema mismatch | Input schemas incompatible under `--schema-mode strict`, union type conflict, duplicate column names, or `validate --expect-schema` contract mismatch |
| `5` | Cloud authentication failed | Missing or invalid S3/GCS/Azure credentials |
| `6` | Invalid format | Unsupported conversion pair or input format; mixed input formats in one glob |
| `7` | Invalid filter | `--filter` expression could not be parsed |
| `8` | Output already exists | parqueteer never overwrites; remove the file or choose another path |
| `9` | Unsupported operation | e.g. reading parquet from stdin, merging MAP columns |
| `10` | Invalid location | Unsupported scheme (`ftp://`) or malformed URL (`s3:/bucket`, `wasb://`) |

Code `1` is shared by "the check ran and failed" and generic I/O errors; read
stderr when you need to tell them apart. Codes `2`–`10` are always errors.

A multi-file (glob) `info`, `schema`, `stats`, `metadata`, `count` or `validate`
exits with the failed files' code when they all share one (`3` when every
failure is a missing file, `4` when every failure is a contract mismatch), and
`1` when they fail for different reasons. Each file's error goes to stderr with
its path, also under `-q`.

```bash
parqueteer schema diff expected.parquet actual.parquet --format json > diff.json
rc=$?
case $rc in
  0) echo "schemas match" ;;
  1) echo "schemas differ (or I/O error, see stderr)"; exit 1 ;;
  *) echo "could not compare (exit $rc)"; exit 2 ;;
esac
```

---

## Installation

### Option 1: Homebrew (macOS / Linux)

```bash
brew tap yusukensanta/parqueteer
brew install parqueteer
```

### Option 2: Distribution Package

Download the latest `.tgz` (or `.zip`) from the [releases page](https://github.com/yusukensanta/parqueteer/releases/latest), then:

```bash
# Using .tgz
tar xzf parqueteer-VERSION.tgz
cd parqueteer-VERSION/

# Or using .zip
unzip parqueteer-VERSION.zip
cd parqueteer-VERSION/

# Run
bin/parqueteer --help
```

**Note**: Java 21 (LTS) recommended for clean output. Java 25+ may show harmless JVM deprecation warnings from the Scala runtime.

### Option 3: mise (Optional)

If you use [mise](https://mise.jdx.dev), it can install the release `.tgz` directly from GitHub Releases (the build provenance attestation is verified on download):

```bash
# Install the latest release and make it available globally
mise use -g github:yusukensanta/parqueteer

# Or pin a specific version
mise use -g github:yusukensanta/parqueteer@0.10.195

parqueteer --version
```

The launcher needs a Java runtime on `PATH` or in `JAVA_HOME`. If you don't have one, mise can provide it too:

```bash
mise use -g java@corretto-21
```

#### Newest release not picked up by mise

As a supply-chain safeguard, mise skips versions published more recently than its [`minimum_release_age`](https://mise.jdx.dev/configuration/settings.html#minimum_release_age) setting (default: `24h`). For about a day after a release is published, the version marked **Latest** on GitHub Releases can therefore differ from what mise resolves as `latest`:

```bash
$ mise latest github:yusukensanta/parqueteer
0.10.194
mise WARN  1 newer github:yusukensanta/parqueteer release hidden by minimum_release_age
```

The filter applies to `latest`, prefix requests such as `@0.10`, and `mise upgrade`. To install the newest release before the window has passed, either pin the exact version (exact versions are not filtered) or set the age explicitly for that one command:

```bash
# Pin the exact version shown on GitHub Releases
mise use -g github:yusukensanta/parqueteer@0.10.195

# Or turn the delay off for this command only
mise use -g --minimum-release-age 0s github:yusukensanta/parqueteer
```

Prefer leaving the default in place for everyday use; the delay gives time for a compromised release to be noticed and pulled before it reaches your machine.

### Build from Source

```bash
git clone https://github.com/yusukensanta/parqueteer.git
cd parqueteer

# Quick start with Make (recommended)
make setup-dev    # One-time setup
make compile      # Build the project
make assembly     # Create standalone JAR

# Or use sbt directly
sbt compile
sbt assembly
```

**Common commands:**
- `make compile` - Compile the project
- `make test` - Run tests
- `make assembly` - Create fat JAR (target/scala-3.10.1/parqueteer.jar)
- `make package` - Create distribution with launch scripts
- `make clean` - Remove build artifacts

**Prerequisites**:
- Java 21 (or Java 17+)
- SBT 1.11+ (or use `make install` with [mise](https://mise.jdx.dev) for automatic version management)

### Cloud Credentials

**AWS S3**:

Static credentials:
```bash
export AWS_ACCESS_KEY_ID=your_key
export AWS_SECRET_ACCESS_KEY=your_secret
```

AWS SSO (Identity Center):
```bash
# Configure a profile once
aws configure sso --profile my-profile

# Authenticate before use
aws sso login --profile my-profile

# Use the profile
parqueteer read s3://bucket/data.parquet --profile my-profile
# or set as default
export AWS_PROFILE=my-profile
parqueteer read s3://bucket/data.parquet
```

saml2aws (SAML-based SSO):
```bash
# saml2aws writes standard credentials to ~/.aws/credentials
saml2aws login

# Use the generated profile (default: saml)
export AWS_PROFILE=saml
parqueteer read s3://bucket/data.parquet
```

Named profile (any auth method):
```bash
parqueteer read s3://bucket/data.parquet --profile my-profile
```

**Google Cloud**:

User credentials (recommended for local development):
```bash
gcloud auth application-default login
parqueteer read gs://bucket/data.parquet
```

`gcloud auth application-default login` writes credentials to `~/.config/gcloud/application_default_credentials.json` and they are picked up automatically — no environment variable needed.

Service account key file:
```bash
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/key.json
# or
export GCP_SERVICE_ACCOUNT_KEY_FILE=/path/to/key.json
parqueteer read gs://bucket/data.parquet
```

Optional: set project ID with `GCP_PROJECT_ID` or `GOOGLE_CLOUD_PROJECT`.

**Azure**:

Default (no env vars required): tries, in order, environment credentials, workload identity, managed identity (Azure-hosted compute), and your `az login` session. The signed-in identity needs a data role such as `Storage Blob Data Reader` / `Contributor` on the container (the subscription `Owner` role does not grant data access):
```bash
az login
parqueteer read abfss://container@account.dfs.core.windows.net/data.parquet
```

Azure CLI session only:
```bash
export AZURE_AUTH_METHOD=azure_cli
parqueteer read abfss://container@account.dfs.core.windows.net/data.parquet
```

Managed identity only (optionally `AZURE_CLIENT_ID` for a user-assigned identity):
```bash
export AZURE_AUTH_METHOD=managed_identity
parqueteer read abfss://container@account.dfs.core.windows.net/data.parquet
```

Service principal:
```bash
export AZURE_AUTH_METHOD=service_principal
export AZURE_CLIENT_ID=your-client-id
export AZURE_CLIENT_SECRET=your-client-secret
export AZURE_TENANT_ID=your-tenant-id
parqueteer read abfss://container@account.dfs.core.windows.net/data.parquet
```

Shared key:
```bash
export AZURE_AUTH_METHOD=shared_key
export AZURE_STORAGE_KEY=your-storage-key
parqueteer read abfss://container@account.dfs.core.windows.net/data.parquet
```

SAS token:
```bash
export AZURE_AUTH_METHOD=sas_token
export AZURE_STORAGE_SAS_TOKEN=your-sas-token
parqueteer read abfss://container@account.dfs.core.windows.net/data.parquet
```

---

## Requirements

- **Java**: 21 (LTS) recommended for optimal experience
  - Java 21: Clean output, no warnings ✅
  - Java 17: Also fully supported
  - Java 25+: may show JVM deprecation warnings from the Scala runtime
  - Use a current patch release: 21.0.13.1 / 17.0.21.1 or later. Older builds
    trust compromised eMudhra root certificates (CVE-2026-91403,
    CVE-2026-114820), which affects HTTPS connections to S3, GCS and Azure.
    CI is tested on Amazon Corretto.
- **Memory**: Minimum 1GB RAM
- **Disk**: ~1GB for full cloud dependencies

---

## Commands

| Command | Description |
|---------|-------------|
| `read` | Display Parquet file content with optional filtering and format selection |
| `info` | Show file metadata (file size, dates, writer version, compression ratio) |
| `count` | Print total row count from footer metadata (no data scan) |
| `schema FILE` | Column structure — names, types, nullability, compression |
| `stats FILE` | Column statistics — null count, min, max (from file footer) |
| `metadata FILE` | Full footer metadata — key-value pairs, row groups, per-column chunk details |
| `schema diff FILE1 FILE2` | Compare schemas of two Parquet files |
| `write` | Create a Parquet file from JSON, NDJSON, CSV, or LTSV input |
| `convert` | Convert between Parquet, JSON, CSV, NDJSON, and LTSV formats |
| `validate` | Verify Parquet file integrity |
| `merge` | Combine multiple Parquet files into one |
| `config` | Show effective configuration |
| `config --validate` | Check the config file for errors, unknown keys and unapplied settings |
| `completions` | Generate shell completion scripts for bash, zsh, or fish |

Run `parqueteer <command> --help` for per-command options.

---

## Documentation

| Document | Description |
|----------|-------------|
| [docs/BENCHMARKS.md](docs/BENCHMARKS.md) | Benchmark methodology, results matrix, and a metadata-latency comparison against DuckDB/pyarrow/Polars |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Development setup, workflow, and PR guidelines |
| [CHANGELOG.md](CHANGELOG.md) | Version history |
| [SECURITY.md](SECURITY.md) | Security policy and vulnerability reporting |

---

## License

Apache 2.0
