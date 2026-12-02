use std::panic::Location;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::Result;
use crate::error::ErrorInternals as _;

use super::{Backend, Connection, DatabaseManager, Driver, Entry};
use crate::time::ExactDuration;

/// A bound value as query listeners see it.
///
/// A listener always sees the value's Rust type. It sees the value itself only when the query bound
/// it with `bind_visible`.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Binding {
    /// The Rust type of the bound value, as `std::any::type_name` reports it.
    pub type_name: &'static str,
    /// The value's `Debug` output, or `None` unless the query bound it with `bind_visible`.
    pub value: Option<String>,
}

/// Details about a query that ran, which query listeners receive.
///
/// A failed query's [`QueryError`] holds these details too.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct QueryInfo {
    /// The name of the connection the query ran on.
    pub connection: String,
    /// The connection's SQL dialect, which tells MariaDB from MySQL.
    pub driver: Driver,
    /// The SQL as sent, with placeholders and without bound values.
    pub sql: String,
    /// The bound values, in placeholder order.
    pub bindings: Vec<Binding>,
    /// Whether a read method, such as `select`, ran the query. A read may still have run on the
    /// writer, such as inside a transaction or after a sticky write.
    pub read: bool,
    /// Whether the query joined a transaction open on its connection without going through `tx`.
    pub joined_transaction: bool,
    /// How long the database took to run the query, not counting the wait for a pooled connection.
    pub elapsed: ExactDuration,
    /// Where the application built the query, such as its `db::query!` call. A transaction's begin,
    /// commit, rollback, or savepoint points inside Laravel.
    pub location: &'static Location<'static>,
}

impl QueryInfo {
    /// The query's error, located where the application built the query.
    pub(super) fn error(&self, error: sqlx::Error) -> crate::Error {
        let reason = match error.as_database_error() {
            Some(database) => database.message().to_owned(),
            None => error.to_string(),
        };
        let context = QueryError {
            reason,
            query: self.clone(),
        };

        self.locate(crate::Error::wrap(error, context).stating_its_causes())
    }

    /// Points `error` at the application's query while keeping its trace for the debug page's application frame.
    pub(super) fn locate(&self, error: crate::Error) -> crate::Error {
        error.returned_at(self.location)
    }
}

/// The context of a failed query: the database's reason and the query that failed.
///
/// The error's message starts with the reason, followed by the connection, the driver, and the SQL
/// with its placeholders:
///
/// ```text
/// no such table: posts (Connection: primary, Driver: SQLite, SQL: SELECT * FROM posts)
/// ```
///
/// [`Error::is`](crate::Error::is) still reports a failed query's error as a
/// [`sqlx::Error`](super::sqlx::Error). To read the failed query, call
/// [`Error::downcast_ref`](crate::Error::downcast_ref) with `QueryError`:
///
/// ```no_run
/// # async fn example() -> laravel::Result<()> {
/// use laravel::db::{self, QueryError};
///
/// let error = db::query!("SELECT * FROM posts").select().await.unwrap_err();
///
/// if let Some(failed) = error.downcast_ref::<QueryError>() {
///     tracing::warn!(connection = %failed.query.connection, sql = %failed.query.sql, "{error}");
/// }
/// # Ok(()) }
/// ```
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct QueryError {
    reason: String,
    /// The query that failed.
    pub query: QueryInfo,
}

impl std::fmt::Display for QueryError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let QueryInfo {
            connection,
            driver,
            sql,
            ..
        } = &self.query;

        write!(
            formatter,
            "{} (Connection: {connection}, Driver: {driver}, SQL: {sql})",
            self.reason
        )
    }
}

impl std::error::Error for QueryError {}

/// What a failed query's span exports: the database's code for the error, never its message, which
/// can quote a bound value.
fn summary(error: &(dyn std::error::Error + 'static)) -> Option<crate::foundation::telemetry::Summary> {
    use crate::foundation::telemetry::Summary;

    let error = error.downcast_ref::<sqlx::Error>()?;
    let Some(database) = error.as_database_error() else {
        return Some(Summary::new("_OTHER", "database error"));
    };
    #[cfg(feature = "database-mysql")]
    if let Some(mysql) = database.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>() {
        let number = mysql.number().to_string();
        return Some(Summary::new(&number, format!("database error {number}")).with_response_status_code(number));
    }

    Some(match database.code() {
        Some(code) => Summary::new(&*code, format!("database error {code}")).with_response_status_code(code),
        None => Summary::new("_OTHER", "database error"),
    })
}

inventory::submit! { crate::foundation::telemetry::Summarizer(summary) }

type Listener = Arc<dyn Fn(&QueryInfo) + Send + Sync>;
type Before = Arc<dyn Fn(&QueryInfo) -> Result<()> + Send + Sync>;
type BeforeTransaction = Arc<dyn Fn(&str, usize) -> Result<()> + Send + Sync>;

#[derive(Default)]
struct Hooks {
    listeners: Vec<Listener>,
    before: Vec<Before>,
    before_transaction: Vec<BeforeTransaction>,
}

#[derive(Default)]
pub(super) struct Diagnostics(Mutex<Hooks>);

impl Diagnostics {
    fn hooks(&self) -> MutexGuard<'_, Hooks> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn listen(&self, callback: impl Fn(&QueryInfo) + Send + Sync + 'static) {
        self.hooks().listeners.push(Arc::new(callback));
    }

    pub(super) fn before(&self, callback: impl Fn(&QueryInfo) -> Result<()> + Send + Sync + 'static) {
        self.hooks().before.push(Arc::new(callback));
    }

    pub(super) fn before_transaction(&self, callback: impl Fn(&str, usize) -> Result<()> + Send + Sync + 'static) {
        self.hooks().before_transaction.push(Arc::new(callback));
    }
}

impl Entry {
    pub(super) fn before_transaction(&self, level: usize) -> Result<()> {
        for callback in self.hooks(|hooks| &hooks.before_transaction) {
            callback(&self.name, level)?;
        }
        Ok(())
    }

    pub(super) fn before_query(&self, info: &QueryInfo) -> Result<()> {
        for callback in self.hooks(|hooks| &hooks.before) {
            callback(info)?;
        }
        Ok(())
    }

    pub(super) fn record_query(&self, info: &QueryInfo) {
        for listener in self.hooks(|hooks| &hooks.listeners) {
            listener(info);
        }
    }

    fn hooks<T: Clone>(&self, select: impl Fn(&Hooks) -> &Vec<T>) -> Vec<T> {
        [&self.global_diagnostics, &self.diagnostics]
            .into_iter()
            .flat_map(|diagnostics| select(&diagnostics.hooks()).clone())
            .collect()
    }
}

impl DatabaseManager {
    /// Call `callback` before every connection begins a transaction or savepoint. Returning an error
    /// stops the transaction from beginning and returns that error.
    ///
    /// The callback receives the connection name and the nesting level the transaction begins in:
    /// 0 for a root transaction, and 1 or more for a savepoint.
    pub fn before_starting_transaction(&self, callback: impl Fn(&str, usize) -> Result<()> + Send + Sync + 'static) {
        self.diagnostics.before_transaction(callback);
    }

    /// Call `callback` after each successful query on every connection. See [`db::listen`](super::listen).
    ///
    /// ```no_run
    /// # fn example(manager: &laravel::db::DatabaseManager) {
    /// manager.listen(|query| {
    ///     tracing::debug!(connection = %query.connection, sql = %query.sql, elapsed = ?query.elapsed);
    /// });
    /// # }
    /// ```
    pub fn listen(&self, callback: impl Fn(&QueryInfo) + Send + Sync + 'static) {
        self.diagnostics.listen(callback);
    }

    /// Call `callback` before every query on every connection runs, before the query acquires a
    /// pooled connection.
    ///
    /// Returning an error stops the query, and the query returns that error. Native `SQLx` queries
    /// don't call `callback`.
    pub fn before_executing(&self, callback: impl Fn(&QueryInfo) -> Result<()> + Send + Sync + 'static) {
        self.diagnostics.before(callback);
    }
}

impl<DB: Backend> Connection<DB> {
    /// Call `callback` before this connection begins a transaction or savepoint. See
    /// [`DatabaseManager::before_starting_transaction`].
    pub fn before_starting_transaction(&self, callback: impl Fn(&str, usize) -> Result<()> + Send + Sync + 'static) {
        self.entry.diagnostics.before_transaction(callback);
    }

    /// Call `callback` after each successful query on this connection. See [`db::listen`](super::listen).
    pub fn listen(&self, callback: impl Fn(&QueryInfo) + Send + Sync + 'static) {
        self.entry.diagnostics.listen(callback);
    }

    /// Call `callback` before every query on this connection. See
    /// [`DatabaseManager::before_executing`].
    pub fn before_executing(&self, callback: impl Fn(&QueryInfo) -> Result<()> + Send + Sync + 'static) {
        self.entry.diagnostics.before(callback);
    }
}

/// Return whether `error` is a database's unique constraint violation, such as a duplicate email
/// address.
///
/// ```no_run
/// # async fn example() -> laravel::Result<()> {
/// use laravel::db;
///
/// let email = "taylor@example.com";
///
/// match db::query!("INSERT INTO subscribers (email) VALUES ({email})").insert().await {
///     Ok(_) => {}
///     Err(error) if db::is_unique_violation(&error) => {
///         // Already subscribed...
///     }
///     Err(error) => return Err(error),
/// }
/// # Ok(()) }
/// ```
#[must_use]
pub fn is_unique_violation(error: &crate::Error) -> bool {
    matches!(error.downcast_ref::<sqlx::Error>(), Some(sqlx::Error::Database(error)) if error.is_unique_violation())
}

/// Return whether `error` is a foreign key constraint violation from the database, such as
/// referencing a missing parent row or deleting a row that another table still references.
#[must_use]
pub fn is_foreign_key_violation(error: &crate::Error) -> bool {
    matches!(
        error.downcast_ref::<sqlx::Error>(),
        Some(sqlx::Error::Database(error)) if error.is_foreign_key_violation()
    )
}

/// Return whether `error` is a `CHECK` constraint violation from the database.
#[must_use]
pub fn is_check_violation(error: &crate::Error) -> bool {
    matches!(error.downcast_ref::<sqlx::Error>(), Some(sqlx::Error::Database(error)) if error.is_check_violation())
}

/// Server messages that mean the connection should be replaced. A failed-over primary keeps answering, but
/// as a read-only replica, and PlanetScale's proxies report a shard or branch they can't reach as an
/// ordinary error with only its message to go on.
const LOST_CONNECTION_MESSAGES: [&str; 14] = [
    // A MySQL replica, such as a primary demoted by a failover, and a server going away...
    "read-only option so it cannot execute this statement",
    "server is shutting down",
    // PlanetScale MySQL, through Vitess...
    "vtgate connection error: no healthy endpoints",
    "primary is not serving, there may be a reparent operation in progress",
    "current keyspace is being resharded",
    "no healthy tablet available",
    "transaction pool connection limit exceeded",
    // PlanetScale PostgreSQL and its PgBouncer...
    "no primary available for branch",
    "no replica available for branch",
    "no running members available for branch",
    "failed to connect to upstream",
    "failed to send startup message",
    "failed to read startup message",
    "canceling statement due to conflict with recovery",
];

/// Return whether `error` means the connection broke, or reached a server that can't serve it, such
/// as a primary demoted to a read-only replica. Authentication and SQL errors return `false`.
#[must_use]
pub fn is_lost_connection(error: &crate::Error) -> bool {
    match error.downcast_ref::<sqlx::Error>() {
        Some(sqlx::Error::Io(error)) => matches!(
            error.kind(),
            std::io::ErrorKind::UnexpectedEof
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::ConnectionAborted
                | std::io::ErrorKind::BrokenPipe
                | std::io::ErrorKind::NotConnected
        ),
        Some(sqlx::Error::Database(error)) => is_lost_database_error(error.as_ref()),
        _ => false,
    }
}

/// Whether the server's error means the connection broke or reached a server that can't serve it.
pub(super) fn is_lost_database_error(error: &dyn sqlx::error::DatabaseError) -> bool {
    is_lost_mysql_connection(error)
        || error.code().is_some_and(|code| {
            code.starts_with("08")
                || matches!(
                    code.as_ref(),
                    // A read-only server, a shutdown, and PostgreSQL's idle timeouts, which end
                    // the session...
                    "25006" | "25P03" | "57P01" | "57P02" | "57P03" | "57P05"
                )
        })
        || LOST_CONNECTION_MESSAGES
            .iter()
            .any(|message| error.message().contains(message))
}

#[cfg(feature = "database-mysql")]
fn is_lost_mysql_connection(error: &dyn sqlx::error::DatabaseError) -> bool {
    // 4031 is ER_CLIENT_INTERACTION_TIMEOUT. Other lost connections surface as I/O errors or 08 states...
    error
        .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
        .is_some_and(|error| error.number() == 4031)
}

#[cfg(not(feature = "database-mysql"))]
fn is_lost_mysql_connection(_: &dyn sqlx::error::DatabaseError) -> bool {
    false
}
