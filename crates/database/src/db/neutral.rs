//! Connections, queries, rows, and transactions that choose their backend at run time from the
//! connection's configuration.

macro_rules! dispatch {
    ($receiver:expr, AnyTransaction, $value:ident => $expression:expr) => {
        dispatch!(@native $receiver, AnyTransaction, $value => $expression)
    };
    ($receiver:expr, $kind:ident, $value:ident => $expression:expr) => {
        dispatch!(@native $receiver, $kind, $value => $expression, $kind::D1($value) => $expression)
    };
    ($receiver:expr, $kind:ident, $value:ident => $expression:expr, $error:ident => $failed:expr) => {
        dispatch!(@native $receiver, $kind, $value => $expression,
            $kind::D1($value) => $expression, $kind::Failed($error) => $failed)
    };
    (@native $receiver:expr, $kind:ident, $value:ident => $expression:expr $(, $pattern:pat => $extra:expr)*) => {
        match $receiver {
            #[cfg(feature = "database-postgres")]
            $kind::Postgres($value) => $expression,
            #[cfg(feature = "database-mysql")]
            $kind::MySql($value) => $expression,
            #[cfg(feature = "database-sqlite")]
            $kind::Sqlite($value) => $expression,
            $($pattern => $extra,)*
        }
    };
}

macro_rules! native_from {
    ($kind:ident $(<$lifetime:lifetime>)?, $postgres:ty, $mysql:ty, $sqlite:ty) => {
        #[cfg(feature = "database-postgres")]
        impl $(<$lifetime>)? From<$postgres> for $kind $(<$lifetime>)? {
            fn from(value: $postgres) -> Self { Self::Postgres(value) }
        }
        #[cfg(feature = "database-mysql")]
        impl $(<$lifetime>)? From<$mysql> for $kind $(<$lifetime>)? {
            fn from(value: $mysql) -> Self { Self::MySql(value) }
        }
        #[cfg(feature = "database-sqlite")]
        impl $(<$lifetime>)? From<$sqlite> for $kind $(<$lifetime>)? {
            fn from(value: $sqlite) -> Self { Self::Sqlite(value) }
        }
    };
}

mod d1;
#[cfg(feature = "database-d1")]
mod d1_http;
mod json;
mod query;
mod row;
mod temporal;
mod transaction;
mod value;

use std::fmt;
use std::sync::Arc;

use crate::Result;
use crate::config::database::ConnectionConfig;

use super::{Backend, Connection, Entry, Literal, QueryInfo, sqlx};

pub use d1::{D1Connection, D1Executor, D1Future, D1Result};
#[cfg(feature = "database-d1")]
pub(super) use d1_http::D1HttpClient;
pub use json::JsonElement;
pub(crate) use query::RowReader;
pub use query::{AnyQuery, AnyQueryResult, AnyResultSet};
#[doc(hidden)]
pub use row::__decode_enum;
pub(crate) use row::read;
pub use row::{AnyRow, ColumnIndex, Decode, FromRow};
pub(crate) use temporal::truncate_timestamp;
pub use transaction::AnyTransaction;
pub use value::Nullable;
pub use value::{EncodedJson, Value};

/// The SQL dialect a connection uses.
///
/// MySQL and MariaDB share a `SQLx` backend, but each accepts statements the other rejects, so
/// they're separate dialects. A `mariadb://` URL or
/// [`ConnectionConfig::mariadb`](crate::config::database::ConnectionConfig::mariadb) selects MariaDB.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Driver {
    /// PostgreSQL.
    Postgres,
    /// MySQL.
    MySql,
    /// MariaDB.
    MariaDb,
    /// SQLite.
    Sqlite,
}

/// The database's name, such as `PostgreSQL` or `MariaDB`.
impl fmt::Display for Driver {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Postgres => "PostgreSQL",
            Self::MySql => "MySQL",
            Self::MariaDb => "MariaDB",
            Self::Sqlite => "SQLite",
        })
    }
}

impl Driver {
    /// Whether an insert can return the row it inserted, with `returning`. MariaDB can from 10.5,
    /// and the bundled SQLite from 3.35.
    pub(crate) const fn returns_inserted_rows(self) -> bool {
        !matches!(self, Self::MySql)
    }
}

/// A handle to a connection on any enabled backend, chosen at run time from its configuration.
///
/// [`db::connection`](super::connection) and [`db::default_connection`](super::default_connection)
/// return one. Its queries bind any [`Value`] and return [`AnyRow`]s. Clones share the connection's
/// pools, which open on the first query that needs them. Call [`typed`](Self::typed) for a
/// [`Connection`] on one backend.
///
/// ```no_run
/// # async fn example() -> laravel::Result<()> {
/// let connection = laravel::db::default_connection()?;
/// let email = "taylor@example.com";
///
/// let user = laravel::db::query!(connection, "SELECT email FROM users WHERE email = {email}")
///     .select_one()
///     .await?;
///
/// if let Some(user) = user {
///     let email: String = user.try_get("email")?;
/// }
/// # Ok(()) }
/// ```
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum AnyConnection {
    /// A Cloudflare D1 connection using the SQLite dialect.
    D1(D1Connection),
    /// A managed PostgreSQL connection.
    #[cfg(feature = "database-postgres")]
    Postgres(Connection<sqlx::Postgres>),
    /// A managed MySQL connection.
    #[cfg(feature = "database-mysql")]
    MySql(Connection<sqlx::MySql>),
    /// A managed SQLite connection.
    #[cfg(feature = "database-sqlite")]
    Sqlite(Connection<sqlx::Sqlite>),
}

native_from!(
    AnyConnection,
    Connection<sqlx::Postgres>,
    Connection<sqlx::MySql>,
    Connection<sqlx::Sqlite>
);

impl AnyConnection {
    pub(super) fn new(entry: Arc<Entry>) -> Result<Self> {
        if entry.d1.is_some() {
            return Ok(Self::D1(D1Connection { entry }));
        }
        #[cfg(feature = "database-postgres")]
        if sqlx::Postgres::accepts(&entry.config.source) {
            return Connection::<sqlx::Postgres>::new(entry).map(Into::into);
        }
        #[cfg(feature = "database-mysql")]
        if sqlx::MySql::accepts(&entry.config.source) {
            return Connection::<sqlx::MySql>::new(entry).map(Into::into);
        }
        #[cfg(feature = "database-sqlite")]
        if sqlx::Sqlite::accepts(&entry.config.source) {
            return Connection::<sqlx::Sqlite>::new(entry).map(Into::into);
        }

        Err(crate::error::fail(format!(
            "database connection `{}` uses an unsupported or disabled driver",
            entry.name
        )))
    }

    /// Return a handle whose queries don't join a transaction open on this connection. See
    /// [`Connection::outside_transaction`].
    #[must_use]
    pub fn outside_transaction(self) -> Self {
        dispatch!(self, AnyConnection, connection => connection.outside_transaction().into())
    }

    /// Whether this task's queries on this connection join an open transaction.
    pub(crate) fn in_transaction(&self) -> bool {
        dispatch!(self, AnyConnection, connection => connection.in_transaction())
    }

    /// Where writes go: a test's own database, the writer's first URL, or the connection's source.
    pub(crate) fn writer_source(&self) -> crate::config::database::Source {
        dispatch!(self, AnyConnection, connection => connection.entry.writer_source())
    }

    /// The application's base path, which a relative SQLite file is in.
    pub(crate) fn base_path(&self) -> std::path::PathBuf {
        dispatch!(self, AnyConnection, connection => connection.entry.base_path.clone())
    }

    /// Return the name the connection is registered under, or `on-demand` for one from
    /// [`DatabaseManager::connect`](super::DatabaseManager::connect).
    #[must_use]
    pub fn name(&self) -> &str {
        dispatch!(self, AnyConnection, connection => connection.name())
    }

    /// Return the connection's SQL dialect, for SQL that differs between databases.
    #[must_use]
    pub fn driver(&self) -> Driver {
        dispatch!(self, AnyConnection, connection => connection.driver())
    }

    /// Return `SQLx`'s name for the backend, such as `PostgreSQL`, `MySQL`, or `SQLite`.
    #[must_use]
    pub const fn driver_name(&self) -> &'static str {
        dispatch!(self, AnyConnection, connection => connection.driver_name())
    }

    /// Return the configuration this handle was created with. It may hold credentials, so don't log
    /// or serialize it.
    #[must_use]
    pub fn configuration(&self) -> &ConnectionConfig {
        dispatch!(self, AnyConnection, connection => connection.configuration())
    }

    /// Return a [`Connection`] on the backend `DB` for the same connection, sharing its pools.
    ///
    /// # Errors
    ///
    /// Returns an error when the connection uses another backend.
    pub fn typed<DB: Backend>(&self) -> Result<Connection<DB>> {
        dispatch!(self, AnyConnection, connection => connection.retyped())
    }

    /// Start a raw SQL query with the backend's own placeholders, `$1` on PostgreSQL and `?` on MySQL
    /// and SQLite. Bind a value for each with [`AnyQuery::bind`].
    ///
    /// Prefer [`db::query!`](super::query!), which writes the placeholders for you. See
    /// [`Connection::query`] for SQL built at run time.
    #[track_caller]
    pub fn query(&self, sql: impl sqlx::SqlSafeStr) -> AnyQuery<'static> {
        dispatch!(self, AnyConnection, connection => connection.query(sql).into())
    }

    /// Begin a transaction on this connection's writer, which you commit or roll back yourself. See
    /// [`Connection::begin`].
    ///
    /// # Errors
    ///
    /// Returns an error when a writer connection can't be acquired, the database can't begin the
    /// transaction, or a `before_starting_transaction` guard rejects it.
    pub async fn begin(&self) -> Result<AnyTransaction<'static>> {
        dispatch!(self, AnyConnection, connection => connection.begin().await.map(Into::into))
    }

    /// Run `callback` in a transaction on this connection, returning the callback's value. The
    /// transaction commits when the callback returns `Ok`, and rolls back when it returns an error.
    /// See [`db::transaction`](super::transaction).
    ///
    /// ```no_run
    /// # async fn example() -> laravel::Result<()> {
    /// use laravel::db;
    ///
    /// db::connection("reporting")?
    ///     .transaction(async |tx| {
    ///         db::query!(tx, "DELETE FROM daily_totals WHERE day < '2026-01-01'").delete().await?;
    ///
    ///         Ok(())
    ///     })
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns the callback's error after rolling back. Also returns an error when the transaction
    /// can't begin, commit, or roll back, or when [`after_commit`](super::after_commit) work fails
    /// after the commit, as an [`AfterCommitError`](super::AfterCommitError).
    pub async fn transaction<T, F>(&self, callback: F) -> Result<T>
    where
        F: AsyncFnOnce(&mut AnyTransaction<'_>) -> Result<T>,
    {
        super::transaction::run_once(self.begin(), callback).await
    }

    /// Run `callback` in a transaction, and run it again from the start when the database cancels
    /// the transaction for a deadlock or serialization failure.
    ///
    /// `attempts` counts the first attempt. To learn which errors retry, see
    /// [`Connection::transaction_with_attempts`].
    ///
    /// # Errors
    ///
    /// Returns an error when `attempts` is 0, an error doesn't retry, or the last attempt fails.
    pub async fn transaction_with_attempts<T, F>(&self, attempts: u32, callback: F) -> Result<T>
    where
        F: AsyncFnOnce(&mut AnyTransaction<'_>) -> Result<T> + Clone,
    {
        let (attempts, retryable) = dispatch!(self, AnyConnection, connection => connection.retry_policy(attempts));
        super::transaction::run(attempts, || self.begin(), callback, retryable).await
    }

    /// Send this connection's reads to the writer for the rest of the current request or command.
    /// See [`Connection::use_write_connection_when_reading`].
    ///
    /// # Panics
    ///
    /// Panics outside an application context. Call a query's `use_write_connection` there instead.
    #[track_caller]
    pub fn use_write_connection_when_reading(&self, value: bool) -> &Self {
        dispatch!(self, AnyConnection, connection => { connection.use_write_connection_when_reading(value); });
        self
    }

    /// Return whether a write on this connection has run in the current request or command. See
    /// [`Connection::has_modified_records`].
    #[must_use]
    pub fn has_modified_records(&self) -> bool {
        dispatch!(self, AnyConnection, connection => connection.has_modified_records())
    }

    /// Set whether the current request or command has written to this connection. See
    /// [`Connection::set_record_modification_state`].
    ///
    /// # Panics
    ///
    /// Panics outside an application context.
    #[track_caller]
    pub fn set_record_modification_state(&self, value: bool) {
        dispatch!(self, AnyConnection, connection => connection.set_record_modification_state(value));
    }

    /// Close the connection's pools. See [`Connection::disconnect`].
    pub fn disconnect(&self) {
        dispatch!(self, AnyConnection, connection => connection.disconnect());
    }

    /// Close the connection's pools and wait until their checked-out connections are returned. See
    /// [`Connection::close`].
    pub async fn close(&self) {
        dispatch!(self, AnyConnection, connection => connection.close().await);
    }

    /// Return the writer's version string. Each call runs a query.
    ///
    /// # Errors
    ///
    /// Returns an error when the query fails, or the server returns no version.
    pub async fn server_version(&self) -> Result<String> {
        dispatch!(self, AnyConnection, connection => connection.server_version().await)
    }

    /// Write `value` as a SQL literal for this connection's dialect. See [`Connection::escape`].
    ///
    /// # Errors
    ///
    /// Returns an error for a NaN or infinite float, or text that contains a NUL character.
    pub fn escape<'a>(&self, value: impl Into<Literal<'a>>) -> Result<sqlx::SqlStr> {
        dispatch!(self, AnyConnection, connection => connection.escape(value))
    }

    /// Call `callback` after each successful query on this connection. See [`db::listen`](super::listen).
    pub fn listen(&self, callback: impl Fn(&QueryInfo) + Send + Sync + 'static) {
        dispatch!(self, AnyConnection, connection => connection.listen(callback));
    }

    /// Call `callback` before every query on this connection. Returning an error stops the query.
    /// See [`DatabaseManager::before_executing`](super::DatabaseManager::before_executing).
    pub fn before_executing(&self, callback: impl Fn(&QueryInfo) -> Result<()> + Send + Sync + 'static) {
        dispatch!(self, AnyConnection, connection => connection.before_executing(callback));
    }

    /// Call `callback` before this connection begins a transaction or savepoint. See
    /// [`DatabaseManager::before_starting_transaction`](super::DatabaseManager::before_starting_transaction).
    pub fn before_starting_transaction(&self, callback: impl Fn(&str, usize) -> Result<()> + Send + Sync + 'static) {
        dispatch!(self, AnyConnection, connection => connection.before_starting_transaction(callback));
    }
}
