# Databricks ADBC Driver for Rust

> [!WARNING]
> This implementation is experimental, unsupported, and not currently published
> or distributed. Its API and behavior may change without notice.

This crate implements ADBC 1.1 for Databricks on top of the Databricks SQL
Kernel. It provides the Rust `adbc_core` traits and an optional ADBC C driver
for driver managers and other languages.

## Build

Build the native Rust driver:

```text
cargo build --manifest-path adbc/Cargo.toml --release
```

Enable the optional ADBC C interface with the `ffi` feature:

```text
cargo build --manifest-path adbc/Cargo.toml --release --features ffi
```

The ADBC crate is a standalone Cargo workspace in this repository and depends
directly on the kernel's Rust crate.

## Connect from Rust

Create a driver and configure it with your Databricks workspace, SQL warehouse,
and credentials:

```rust,no_run
use adbc_core::options::{OptionDatabase, OptionValue};
use adbc_core::{Database as _, Driver as _};
use databricks_adbc::Driver;

let mut driver = Driver;
let database = driver.new_database_with_opts([
    (
        OptionDatabase::Uri,
        OptionValue::String("https://example.cloud.databricks.com".into()),
    ),
    (
        OptionDatabase::Other("adbc.databricks.http_path".into()),
        OptionValue::String("/sql/1.0/warehouses/warehouse-id".into()),
    ),
    (
        OptionDatabase::Other("adbc.databricks.auth.token".into()),
        OptionValue::String(std::env::var("DATABRICKS_TOKEN")?),
    ),
])?;
# Ok::<(), Box<dyn std::error::Error>>(())
```

## Authentication and configuration

The driver supports personal access tokens, OAuth machine-to-machine and
user-to-machine flows, private-key OAuth, and Azure service principals.

Configuration is available for catalogs and schemas, session settings, HTTP
and proxy behavior, TLS, logging, telemetry, result fetching, query execution,
and metadata. Supply credentials at runtime and do not place them in source
code, manifests, logs, or connection URLs.

LZ4 compression is enabled by default for Arrow query results. Set the database
option `adbc.databricks.enable_query_result_lz4_compression` to `"false"` or
integer `0` to request uncompressed results.

## Supported functionality

The driver supports query and update execution, parameter binding,
cancellation, Arrow result streaming, and ADBC metadata operations such as
`GetInfo`, `GetObjects`, and table schema discovery. It also supports an
optional C interface and native Rust asynchronous submission and polling.

Partitioned execution, statistics, and progress reporting are not currently
implemented.

## Transactions

Transaction control is disabled by default for compatibility. Set the database
option `adbc.databricks.ignore_transactions` to the string `"false"` before
opening a connection to enable it. Native connections start with autocommit on
under either policy. With the default policy, disabling autocommit returns
`NotImplemented`. Under either policy, native `commit()` and `rollback()` return
`InvalidState` while autocommit is on. With the default policy, the DBAPI wrapper
warns and stays in autocommit when its default connect requests autocommit off.
With the opt-in, that request succeeds and the wrapper starts in manual mode.

After opting in, set `OptionConnection::AutoCommit` to `"false"` and use the
connection's `commit()` and `rollback()` methods. Commit and rollback require
autocommit off and leave it off. Repeating the current autocommit setting is a
no-op. Enabling autocommit with pending work returns the server error without
committing; commit or roll back first. Failed mode changes preserve the previous
autocommit value. Dropping the connection closes its server session, rolling
back pending work.

Multi-statement transactions require a Databricks SQL warehouse configured to
support them and catalog-managed tables. Server restrictions and transaction
errors still apply. The ADBC isolation-level option is unsupported. Mixing SQL
transaction statements with the connection transaction API has undefined
behavior under ADBC; use one approach consistently.

## Volume file operations

Set the statement option `adbc.databricks.statement.staging_allowed_local_paths`
to a JSON array of local directories to run the file transfer for a Volume
`PUT`, `GET` or `REMOVE` before results are returned; the instruction row stays
readable. Local paths, with symlinks resolved, must be inside one of those
directories, and `[]` allows only `REMOVE`. The option stays set until it is set
to JSON `null`. Without it, `execute` returns the server's instruction row and
moves no file, and `execute_update` fails with `InvalidState`. `REMOVE` of a
missing object succeeds. `PUT` from an input stream is not supported.
`SocketTimeout` also limits how long a transfer may go without progress.

## Compatibility and status

The current implementation targets Rust 1.89+, Rust edition 2021, ADBC 1.1,
and Arrow 59. Linux x86-64 is the currently validated platform.

TLS uses rustls with aws-lc-rs on every platform and offers the post-quantum
key exchange `X25519MLKEM768` first. Set `DATABRICKS_KERNEL_DISABLE_PQC=1` to
offer only classical groups. A Rust application that uses its own rustls crypto
provider must install it before opening the first connection.

The driver remains experimental. Publishing, platform qualification, and
support commitments require separate release-readiness review.
