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
let mut database = driver.new_database_with_opts([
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

A multi-statement transaction lets several statements on the same connection
commit or roll back together. With autocommit on, each statement commits
separately. Turn autocommit off to group statements, then call `commit()` to
keep their changes or `rollback()` to discard them.

Multi-statement transactions require a Databricks SQL warehouse configured to
support them and catalog-managed tables. Server restrictions and transaction
errors still apply.

Two settings control transaction use:

| Setting | Default | To use transactions |
| --- | --- | --- |
| Database option `adbc.databricks.ignore_transactions` | `"true"` | Set to `"false"` before opening a connection to allow turning autocommit off. |
| Connection option `OptionConnection::AutoCommit` | `"true"` | Set to `"false"` to enter manual transaction mode. |

The database option preserves existing applications' autocommit behavior.
Setting `ignore_transactions` to `"false"` allows manual transactions, but
new connections still start with autocommit on. Set `AutoCommit` to
`"false"` on each connection that should group statements.

Continue from the database setup above. This example assumes an existing,
catalog-managed `accounts(account_id, balance)` table in the connection's
current catalog and schema, with rows for account IDs `1` and `2`:

```rust,no_run
use adbc_core::options::OptionConnection;
use adbc_core::{Connection as _, Optionable as _, Statement as _};

database.set_option(
    OptionDatabase::Other("adbc.databricks.ignore_transactions".into()),
    OptionValue::String("false".into()),
)?;
let mut connection = database.new_connection()?;
connection.set_option(
    OptionConnection::AutoCommit,
    OptionValue::String("false".into()),
)?;

let result = (|| -> adbc_core::error::Result<()> {
    let mut statement = connection.new_statement()?;
    statement.set_sql_query("UPDATE accounts SET balance = balance - 100 WHERE account_id = 1")?;
    statement.execute_update()?;
    statement.set_sql_query("UPDATE accounts SET balance = balance + 100 WHERE account_id = 2")?;
    statement.execute_update()?;
    connection.commit()
})();

if let Err(error) = result {
    connection.rollback()?;
    return Err(error.into());
}
# Ok::<(), Box<dyn std::error::Error>>(())
```

Commit and rollback leave manual mode active, so later statements on this
connection need another commit or rollback. Finish pending work before setting
autocommit back to `"true"`: Databricks SQL rejects that change while work is
pending, without committing it. If a mode change fails, the connection reports
its previous autocommit setting. Repeating the current setting is a no-op.
Dropping the connection closes its server session and rolls back pending work.

If `ignore_transactions` stays `"true"`, setting `AutoCommit` to `"false"`
returns `NotImplemented`. The connection's `commit()` and `rollback()`
return `InvalidState` whenever autocommit is on.

The Python ADBC DBAPI wrapper turns autocommit off when it connects, unless
you pass `autocommit=True`. With `ignore_transactions="true"`, it warns
and stays in autocommit. With `"false"`, it starts in manual mode, so call
`commit()` to keep changes. Closing with uncommitted changes discards them.

The ADBC isolation-level option is unsupported. Mixing SQL transaction
statements with the connection transaction API has undefined behavior under
ADBC; use one approach consistently.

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
