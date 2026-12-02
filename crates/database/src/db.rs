//! Database connections and the query builder. The `laravel-rust` package documents them as `laravel::db`.

mod backend;
mod builder;
#[doc(hidden)]
pub use laravel_core::db::callbacks;
mod connection;
pub(crate) use laravel_core::db::defaults;
mod diagnostics;
#[doc(hidden)]
pub mod identifier;
mod literal;
#[doc(hidden)]
pub mod migrations;
mod neutral;
mod pools;
mod query;
mod sanitize;
pub(crate) use laravel_core::db::routing;
pub mod schema;
#[doc(hidden)]
pub mod seeders;
mod transaction;

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use crate::Result;
use crate::config::database::{ConnectionConfig, Database as DatabaseConfig};
use crate::container::Inject;
use crate::context::Internals;

use self::diagnostics::Diagnostics;
use self::migrations::refresh::Refresh;
use self::pools::{Lifecycle, Mode, Pools};
use self::routing::RoutingState;

pub use self::backend::Backend;
pub use self::builder::{
    Builder, Condition, Direction, Expr, InOrderOfColumn, IntoColumn, IntoCondition, IntoExpr, IntoList, IntoRows,
    IntoSelections, IntoUpdates, MultipleRecordsFound, Order, OrderColumn, Raw, RecordNotFound, Search, Selection,
    Source, Sql, Values, Vector, all, any, col, excluded, exists, expr, random, search, sub, table, union, union_all,
    vector,
};
/// What the framework's search crate reads from conditions, orders, and queries. `laravel`
/// doesn't export them.
pub use self::builder::{
    BuilderInternals, ColumnTest, ConditionInternals, ExprInternals, Operator, OrderInternals, Test,
};
pub(crate) use self::builder::{ColumnName, ExprKind, On, Requalify, SourceKind, row_number};
pub(crate) use self::builder::{Creates, Entries, Loader, Timestamps};
pub use self::callbacks::{AfterCommitError, after_commit};
pub use self::connection::Connection;
pub use self::diagnostics::{
    Binding, QueryError, QueryInfo, is_check_violation, is_foreign_key_violation, is_lost_connection,
    is_unique_violation,
};
pub use self::literal::Literal;
pub use self::migrations::Migrations;
pub use self::migrations::schema_dump::SchemaDumps;
#[doc(hidden)]
pub use self::migrations::{Migration as __Migration, Step as __Step, StepFuture as __StepFuture};
#[doc(hidden)]
pub use self::neutral::__decode_enum;
pub use self::neutral::{
    AnyConnection, AnyQuery, AnyQueryResult, AnyResultSet, AnyRow, AnyTransaction, ColumnIndex, D1Connection,
    D1Executor, D1Future, D1Result, Decode, Driver, EncodedJson, FromRow, JsonElement, Nullable, Value,
};
pub(crate) use self::neutral::{RowReader, read, truncate_timestamp};
pub use self::query::{Query, ResultSet};
#[doc(hidden)]
pub use self::seeders::{__Seeder, __seed, Seeders};
pub use self::transaction::Transaction;
pub use crate::__db_values as values;
/// Derive [`Embed`](crate::model::Embed) for a struct that a model stores in several columns of its table.
///
/// In this example, a `Money` struct is stored in the `total_amount` and `total_currency` columns,
/// and the model field marked `#[embed]` holds it:
///
/// ```no_run
/// # async fn example() -> laravel::Result<()> {
/// use laravel::db;
/// use laravel::model::{create, model, update};
///
/// #[derive(Clone, Debug, PartialEq, serde::Serialize, db::Embed)]
/// pub struct Money {
///     pub amount: i64,
///     pub currency: String,
/// }
///
/// #[model]
/// pub struct Order {
///     pub id: i64,
///     #[embed]
///     pub total: Money,
/// }
///
/// let price = Money { amount: 1500, currency: "USD".into() };
/// let mut order = create!(Order { total: price.clone() }).await?;
///
/// let large = Order::query().filter(Order::total.amount.gt(1000)).get().await?;
/// let same = Order::query().filter(Order::total.eq(&price)).get().await?;
///
/// update!(order { total: Money { amount: 2000, ..price } }).await?;
/// # Ok(()) }
/// ```
///
/// Each column's name is the model field's name, an underscore, and the struct field's name, such
/// as `total_amount`. `#[embed(prefix = "price")]` uses `price` instead of the model field's name,
/// so the columns are `price_amount` and `price_currency`. `#[embed(prefix = "")]` drops the
/// prefix and the underscore, so the columns are `amount` and `currency`.
///
/// The derive also adds a struct of typed columns, such as `MoneyColumns<M>`, which is the type of
/// `Order::total`. Its fields are [`model::Column`](crate::model::Column)s, and its `eq` method
/// compares every column.
///
/// Setting the field in [`create!`](crate::model::create), [`update!`](crate::model::update), or a
/// [`Fill`](crate::model::Fill) struct writes each of its columns. An update writes only the
/// columns that changed. In `create!`, a struct literal creates a related model, so wrap the value
/// in parentheses, as in `total: (Money { .. })`.
///
/// Each field of the struct must be a column type that binds and decodes, such as a `String`, a
/// number, an `Option`, or a struct that derives `laravel::Newtype`. A struct with generic parameters or no
/// fields is a compile error.
///
/// `create!` checks that a `#[embed]` field has a value, as it does for a required column:
///
/// ```compile_fail,E0080
/// # use laravel::db;
/// # use laravel::model::{create, model};
/// # #[derive(Clone, Debug, serde::Serialize, db::Embed)] pub struct Money { pub amount: i64, pub currency: String }
/// # #[model] pub struct Order { pub id: i64, pub number: String, #[embed] pub total: Money }
/// # async fn example() -> laravel::Result<()> {
/// create!(Order { number: "A-1" }).await?;
/// # Ok(()) }
/// ```
pub use laravel_rust_database_macros::Embed;
/// Derive [`FromRow`](trait@FromRow) for a struct with named fields, mapping each field from the
/// column with the same name.
///
/// `#[db(rename = "column")]` reads a field from a column with another name. `#[db(json)]` decodes
/// a JSON column into a field that implements `Deserialize`. Each field's type must implement
/// [`Decode`]. Mapping ignores extra columns. A missing column, a NULL in a field that isn't an
/// `Option`, or a value of another type returns an error.
///
/// This derive maps rows for `db::query!`, [`AnyQuery`], and the query builder. `SQLx`'s own
/// `query_as` needs `SQLx`'s `FromRow` trait instead.
///
/// ```no_run
/// # async fn example() -> laravel::Result<()> {
/// use laravel::db;
///
/// #[derive(db::FromRow)]
/// struct Subscriber {
///     id: i64,
///     #[db(rename = "email_address")]
///     email: String,
///     #[db(json)]
///     tags: Vec<String>,
/// }
///
/// let subscribers = db::query!("SELECT id, email_address, tags FROM subscribers")
///     .select_as::<Subscriber>()
///     .await?;
/// # Ok(()) }
/// ```
pub use laravel_rust_database_macros::FromRow;
/// Derive binding a serializable type as JSON, and decoding it from a JSON column.
///
/// A type that implements only `Serialize` binds but doesn't decode. When it also implements
/// `Deserialize`, it works as a [`FromRow`](macro@FromRow) field and with `try_get`.
///
/// ```no_run
/// # async fn example() -> laravel::Result<()> {
/// use laravel::db;
///
/// #[derive(serde::Serialize, db::Json)]
/// struct Preferences { theme: String }
///
/// let preferences = Preferences { theme: "dark".into() };
/// db::query!("INSERT INTO users (preferences) VALUES ({preferences})").insert().await?;
/// # Ok(()) }
/// ```
pub use laravel_rust_database_macros::Json;
/// Compile a directory of migrations into the binary. The `laravel-rust` package documents this
/// macro as `laravel::db::migrations!`.
pub use laravel_rust_database_macros::migrations;
/// Build a raw SQL query that binds the values it captures, returning an [`AnyQuery`] or [`Query`].
///
/// `{value}` or `{user.id}` binds a borrowed value. `{...values}` or `{...user.roles}` binds each
/// item of a borrowed collection, separated by commas. `{...users(name, email)}` expands one
/// parenthesized row per item from those fields. The macro writes each driver's placeholders. An
/// empty expansion fails when the query runs, before it acquires a connection. Write `{{` and `}}`
/// for literal braces, including inside quoted SQL and comments.
///
/// Bindings can't appear inside quotes or comments. `--`, `/* */`, and `#` start comments, except
/// that `#>`, `#>>`, and `#-` are JSON operators. The macro also rejects `?` and `$1` placeholders.
/// For SQL that uses `?` as an operator, call `query` on a connection and bind the values with
/// `bind`.
///
/// The first argument may be a connection or a transaction. The macro evaluates it once and
/// borrows it, so a transaction stays mutably borrowed until the query runs or drops. Without one,
/// the query uses the current default connection. If that connection can't be resolved, running
/// the query returns the error, so the calling function doesn't need to return a `Result`. A query
/// on a connection with a transaction open in this task joins the transaction. To run beside it,
/// pass `connection.outside_transaction()`.
///
/// The database checks the SQL when the query runs. Nothing checks it against your schema at
/// compile time.
///
/// ```no_run
/// # #[cfg(feature = "database-sqlite")]
/// # async fn example() -> laravel::Result<()> {
/// use laravel::db::{self, sqlx::Sqlite};
///
/// let connection = db::default_connection_for::<Sqlite>()?;
/// let email = String::from("taylor@example.com");
/// let roles = vec!["admin", "editor"];
///
/// let users = db::query!(
///     connection,
///     "SELECT * FROM users WHERE email = {email} AND role IN ({...roles})"
/// )
/// .select()
/// .await?;
///
/// let mut transaction = connection.begin().await?;
/// let active = true;
///
/// db::query!(transaction, "UPDATE users SET active = {active} WHERE email = {email}")
///     .update()
///     .await?;
///
/// transaction.commit().await?;
///
/// // The macro only borrowed `email` and `roles`, so they're still usable...
/// println!("{email}: {} roles", roles.len());
/// # Ok(()) }
/// ```
///
/// ```no_run
/// # async fn example() -> laravel::Result<()> {
/// let email = "taylor@example.com";
///
/// let user = laravel::db::query!("SELECT id FROM users WHERE email = {email}")
///     .select_one()
///     .await?;
///
/// if let Some(user) = user {
///     let id: i64 = user.try_get("id")?;
/// }
/// # Ok(()) }
/// ```
///
/// ```no_run
/// # struct NewUser { name: String, email: String }
/// # async fn bulk(users: Vec<NewUser>) -> laravel::Result<()> {
/// use laravel::db;
///
/// let inserted = db::query!("INSERT INTO users (name, email) VALUES {...users(name, email)}")
///     .insert()
///     .await?;
///
/// println!("{} users inserted", inserted.rows_affected());
/// # Ok(()) }
/// ```
///
/// ```compile_fail
/// use laravel::db::{self, Connection, sqlx::Sqlite};
/// fn invalid(connection: Connection<Sqlite>, email: String) {
///     db::query!(connection, "SELECT '{email}'");
/// }
/// ```
pub use laravel_rust_database_macros::query;
/// Write SQL that the query builder doesn't model, binding captured values.
///
/// A string literal follows `db::query!`'s template rules. `{value}` binds a borrowed value,
/// `{...values}` binds each item of a collection, and `{{` and `}}` are literal braces. The
/// builder writes the placeholders for the connection's driver. The macro returns a [`Raw`], which
/// you may use as a condition, a value, a selected column, an ordering, or a table.
///
/// ```
/// use laravel::db;
///
/// let minimum = 100;
/// let roles = ["admin", "editor"];
/// let query = db::table("users")
///     .add_select([db::raw!("upper(email)").alias("email")])
///     .filter(db::raw!("votes + bonus > {minimum}"))
///     .filter(db::raw!("role in ({...roles})"));
/// ```
///
/// An argument that isn't a string literal must implement `sqlx::SqlSafeStr`, so wrap SQL built at
/// run time in [`AssertSqlSafe`](sqlx::AssertSqlSafe). The builder copies that SQL as written,
/// without bindings, so it may use PostgreSQL's `?` operators:
///
/// ```
/// use laravel::db::{self, sqlx::AssertSqlSafe};
///
/// let function = "max";
/// let latest = db::raw!(AssertSqlSafe(format!("{function}(created_at)")));
/// ```
///
/// A capture inside SQL quotes is a compile error. So are `?` placeholders and row expansions,
/// which only `db::query!` accepts, and a run-time `String` without `AssertSqlSafe`:
///
/// ```compile_fail
/// let name = "Taylor";
/// let fragment = laravel::db::raw!("name = '{name}'");
/// ```
///
/// ```compile_fail
/// let fragment = laravel::db::raw!("votes > ?");
/// ```
///
/// ```compile_fail
/// let users = vec![("Taylor",)];
/// let fragment = laravel::db::raw!("({...users(0)})");
/// ```
///
/// ```compile_fail
/// let fragment = laravel::db::raw!(String::from("votes > 1"));
/// ```
pub use laravel_rust_database_macros::raw;
/// Mark an async function as a seeder, which fills the database with rows.
///
/// A seeder takes no parameters and returns [`laravel::Result<()>`](crate::Result). Its name is the
/// function's name. The application discovers the seeders in its `app` crate. `db:seed` runs one
/// by name, or runs the one marked `default` when you don't give a name:
///
/// ```no_run
/// use laravel::db::seeder;
///
/// #[seeder]
/// pub async fn roles() -> laravel::Result<()> {
///     laravel::db::query!("INSERT INTO roles (name) VALUES ('admin'), ('editor')")
///         .insert()
///         .await?;
///
///     Ok(())
/// }
///
/// #[seeder(default, without_events)]
/// pub async fn database() -> laravel::Result<()> {
///     roles().await?;
///
///     Ok(())
/// }
/// ```
///
/// `db:seed`, `migrate --seed`, and the testing helpers start a seeding run, which is one
/// transaction on the default connection. A failure rolls back the whole run. Within a run, a
/// seeder that has already run returns `Ok(())` without running again, so each seeder may call the
/// seeders it depends on. A seeder called outside a run, such as from a console command, runs
/// every time.
///
/// The attribute takes these options:
///
/// - `default` marks the seeder that `db:seed` and `migrate --seed` run without a name.
/// - `without_events` runs the seeder, and every seeder it calls, inside
///   [`model::without_events`](crate::model::without_events).
///
/// The application doesn't discover a package's seeders, even when the package's provider calls
/// [`Registrar::discover`](crate::container::Registrar::discover). Call them from the application's
/// seeders, or pass them to the testing helpers. To discover another crate's seeders, such as an
/// application's with another library name, use
/// [`with_seeders`](crate::foundation::ApplicationBuilder::with_seeders). The application fails to
/// start when two discovered seeders share a name, or when two are marked `default`.
pub use laravel_rust_database_macros::seeder;
#[doc(hidden)]
pub use serde::Serialize as __Serialize;
#[doc(hidden)]
pub use serde::de::DeserializeOwned as __DeserializeOwned;
/// The `SQLx` crate, re-exported so applications use the same version and driver types as the
/// framework.
pub use sqlx;
/// A wrapper that binds any serializable value as JSON and decodes a JSON column into any
/// deserializable type.
///
/// `Json(None::<i64>)` binds JSON `null`, and `None::<Json<i64>>` binds SQL NULL.
pub use sqlx::types::Json;

struct Entry {
    id: u64,
    name: String,
    config: ConnectionConfig,
    base_path: PathBuf,
    pools: Mutex<Arc<Pools>>,
    diagnostics: Arc<Diagnostics>,
    global_diagnostics: Arc<Diagnostics>,
    lifecycle: Arc<Lifecycle>,
    d1: Option<Arc<dyn D1Executor>>,
}

impl Entry {
    /// A definition with the identity `id`, which a transaction's queries join by. Keep a registered
    /// name's identity when its definition changes, so a transaction open on it keeps its queries.
    fn new(
        id: Option<u64>,
        name: String,
        config: ConnectionConfig,
        manager: &DatabaseManager,
        mode: Mode,
        d1: Option<Arc<dyn D1Executor>>,
    ) -> Arc<Self> {
        static NEXT_ID: AtomicU64 = AtomicU64::new(1);

        let pools = Pools::new(mode, &config);
        Arc::new(Self {
            id: id.unwrap_or_else(|| NEXT_ID.fetch_add(1, Ordering::Relaxed)),
            name,
            config,
            base_path: manager.base_path.clone(),
            pools: Mutex::new(Arc::new(pools)),
            diagnostics: Arc::default(),
            global_diagnostics: Arc::clone(&manager.diagnostics),
            lifecycle: Arc::clone(&manager.lifecycle),
            d1,
        })
    }

    /// The dialect of `DB`'s connections. MySQL and MariaDB share a backend, and the source tells
    /// them apart.
    fn driver<DB: Backend>(&self) -> Driver {
        match DB::DRIVER {
            Driver::MySql if self.config.source.is_mariadb() => Driver::MariaDb,
            driver => driver,
        }
    }

    fn pools(&self) -> Arc<Pools> {
        Arc::clone(&self.pools.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Where writes go: a test's own database, the writer's first URL, or the connection's source.
    fn writer_source(&self) -> crate::config::database::Source {
        use crate::config::database::{Host, Source};

        if let Some(database) = self.pools().mode().database() {
            return database.clone();
        }
        let url = self
            .config
            .write
            .iter()
            .flat_map(|write| &write.hosts)
            .find_map(|host| match host {
                Host::Url(url) => Some(url),
                Host::Address(_) => None,
            });
        match url {
            Some(url) => Source::Url(url.clone()),
            None => self.config.source.clone(),
        }
    }

    fn disconnect(&self) {
        self.connect_with(self.pools().mode().clone());
    }

    /// Replace the pools with fresh ones that connect as `mode` says, and retire the old ones.
    fn connect_with(&self, mode: Mode) -> Arc<Pools> {
        let fresh = Arc::new(Pools::new(mode, &self.config));
        let old = std::mem::replace(&mut *self.pools.lock().unwrap_or_else(PoisonError::into_inner), fresh);
        old.retire();
        old
    }

    fn routing(&self) -> Option<Arc<RoutingState>> {
        crate::context::Context::current().map(|context| context.database_routing(self.id))
    }
}

impl Drop for Entry {
    fn drop(&mut self) {
        let pools = self.pools.get_mut().unwrap_or_else(PoisonError::into_inner);
        pools.retire();
    }
}

struct Registry {
    default: String,
    connections: BTreeMap<String, Arc<Entry>>,
}

/// The application's registered connections and its default connection name.
///
/// The framework registers one manager per application, built from the database configuration.
/// Resolve it with [`manager`]. Registering and looking up connections never opens a database.
///
/// ```no_run
/// # fn example() -> laravel::Result<()> {
/// use laravel::config::database::ConnectionConfig;
/// use laravel::db;
///
/// let manager = db::manager();
///
/// manager.add_connection(
///     "reporting",
///     ConnectionConfig::new("postgres://reports@10.0.0.5/reporting"),
/// );
///
/// let reporting = manager.connection("reporting")?;
/// # Ok(()) }
/// ```
pub struct DatabaseManager {
    id: u64,
    base_path: PathBuf,
    registry: Mutex<Registry>,
    diagnostics: Arc<Diagnostics>,
    lifecycle: Arc<Lifecycle>,
    refresh: OnceLock<Refresh>,
}

impl DatabaseManager {
    /// Build a manager from the database configuration.
    ///
    /// Relative SQLite paths resolve against `base_path`. The manager doesn't parse a connection's
    /// URL or create its pools until the connection is first used.
    pub fn new(config: &DatabaseConfig, base_path: impl Into<PathBuf>) -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(1);

        let manager = Self {
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            base_path: base_path.into(),
            diagnostics: Arc::default(),
            lifecycle: Arc::default(),
            refresh: OnceLock::new(),
            registry: Mutex::new(Registry {
                default: config.default.clone(),
                connections: BTreeMap::new(),
            }),
        };
        for (name, config) in &config.connections {
            manager.add_connection(name, config.clone());
        }

        manager
    }

    /// Register a connection under `name`, replacing any connection already registered there.
    ///
    /// Handles to a replaced connection keep its old configuration and pools, and the pools close
    /// once no handle, query, or transaction uses them. Queries through both old and new handles
    /// still join a transaction that's open on the name. You may call this method in boot hooks, in
    /// `booted` callbacks, and during requests.
    pub fn add_connection(&self, name: impl Into<String>, config: ConnectionConfig) {
        let name = name.into();
        let mode = self.mode(&name);
        let old = {
            let mut registry = self.registry.lock().unwrap_or_else(PoisonError::into_inner);
            let id = registry.connections.get(&name).map(|entry| entry.id);
            let entry = Entry::new(id, name.clone(), config, self, mode, None);
            registry.connections.insert(name, entry)
        };
        drop(old);
    }

    /// Register a D1 connection using Cloudflare's HTTP query API or a compatible proxy.
    ///
    /// `api_base` is the API URL before the `/accounts` segment. The bearer token must grant
    /// access to the database. The transport sends one statement per request and does not
    /// replay failed requests.
    ///
    /// # Errors
    ///
    /// Returns an error if the URL, IDs, or token are invalid, or the HTTP client fails to build.
    #[cfg(feature = "database-d1")]
    pub fn add_d1_http_connection(
        &self,
        name: impl Into<String>,
        api_base: &str,
        account_id: &str,
        database_id: &str,
        token: &str,
    ) -> Result<()> {
        let client = neutral::D1HttpClient::new(api_base, account_id, database_id, token)?;
        self.add_d1_connection(name, Arc::new(client));
        Ok(())
    }

    /// Register a D1 connection with a custom transport for models and the query builder.
    pub fn add_d1_connection(&self, name: impl Into<String>, executor: Arc<dyn D1Executor>) {
        let name = name.into();
        let mut registry = self.registry.lock().unwrap_or_else(PoisonError::into_inner);
        let id = registry.connections.get(&name).map(|entry| entry.id);
        let entry = Entry::new(
            id,
            name.clone(),
            ConnectionConfig::new("d1:"),
            self,
            Mode::Configured,
            Some(executor),
        );
        registry.connections.insert(name, entry);
    }

    /// Set the default connection name for later lookups across the whole application.
    ///
    /// To change the default for one block of code, use [`using_connection`](Self::using_connection).
    pub fn set_default_connection(&self, name: impl Into<String>) {
        let name = name.into();
        self.registry.lock().unwrap_or_else(PoisonError::into_inner).default = name;
    }

    /// Return the default connection name, or the name a surrounding
    /// [`using_connection`](Self::using_connection) set for this task.
    ///
    /// ```no_run
    /// # async fn example() {
    /// let name = laravel::db::manager().default_connection_name();
    /// # }
    /// ```
    pub fn default_connection_name(&self) -> String {
        defaults::name(self.id).unwrap_or_else(|| {
            self.registry
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .default
                .clone()
        })
    }

    /// Return every registered connection name in sorted order, including connections never used.
    ///
    /// ```no_run
    /// # async fn example() {
    /// let names = laravel::db::manager().connection_names();
    /// # }
    /// ```
    pub fn connection_names(&self) -> Vec<String> {
        self.registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .connections
            .keys()
            .cloned()
            .collect()
    }

    /// Return a copy of a connection's configuration. Changing the copy doesn't change the
    /// registered connection. Pass the changed copy to [`add_connection`](Self::add_connection) to
    /// replace it.
    ///
    /// # Errors
    ///
    /// Returns an error when no connection is registered under `name`.
    ///
    /// ```no_run
    /// # async fn example() -> laravel::Result<()> {
    /// let config = laravel::db::manager().configuration("reporting")?;
    /// # Ok(()) }
    /// ```
    pub fn configuration(&self, name: &str) -> Result<ConnectionConfig> {
        Ok(self.entry(name)?.config.clone())
    }

    /// Run `future` with `name` as its default connection, leaving the application's default
    /// unchanged.
    ///
    /// The override applies only inside `future`, including tasks it starts through the framework,
    /// such as with `task::spawn`. Raw `tokio::spawn` tasks and new application scopes don't
    /// inherit it. When `future` finishes, panics, or is dropped, the previous default applies
    /// again. The name isn't checked until a query looks it up.
    ///
    /// ```no_run
    /// # async fn example() -> laravel::Result<()> {
    /// let manager = laravel::db::manager();
    /// manager.using_connection("reporting", async {
    ///     assert_eq!(laravel::db::manager().default_connection_name(), "reporting");
    /// }).await;
    /// # Ok(()) }
    /// ```
    pub async fn using_connection<F: Future>(&self, name: impl Into<String>, future: F) -> F::Output {
        defaults::using(self.id, name.into(), future).await
    }

    /// Return a handle to the default connection, without opening it.
    ///
    /// # Errors
    ///
    /// Returns an error when the default name isn't registered, or its driver's Cargo feature isn't
    /// enabled.
    #[track_caller]
    pub fn default_connection(&self) -> Result<AnyConnection> {
        self.connection(&self.default_connection_name())
    }

    /// Return a handle to the connection registered under `name`, without opening it. Handles to
    /// one connection share its pools. Call [`AnyConnection::typed`] for a [`Connection`] on one
    /// backend.
    ///
    /// # Errors
    ///
    /// Returns an error when `name` isn't registered, or its driver's Cargo feature isn't enabled.
    #[track_caller]
    pub fn connection(&self, name: &str) -> Result<AnyConnection> {
        AnyConnection::new(self.entry(name)?)
    }

    #[track_caller]
    fn entry(&self, name: &str) -> Result<Arc<Entry>> {
        let entry = self
            .registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .connections
            .get(name)
            .cloned();

        match entry {
            Some(entry) => Ok(entry),
            None => Err(crate::error::fail(format!(
                "database connection `{name}` isn't defined"
            ))),
        }
    }

    /// Create a connection that isn't registered under any name. Its [`name`](AnyConnection::name)
    /// is `on-demand`.
    ///
    /// Creating the handle doesn't open a database connection. Keep the handle to reuse its pools,
    /// which close when the last handle drops.
    ///
    /// # Errors
    ///
    /// Returns an error when the configuration's driver feature isn't enabled.
    pub fn connect(&self, config: ConnectionConfig) -> Result<AnyConnection> {
        AnyConnection::new(Entry::new(
            None,
            "on-demand".into(),
            config,
            self,
            Mode::Configured,
            None,
        ))
    }

    /// How a connection named `name` connects: as configured, or as a test's.
    fn mode(&self, name: &str) -> Mode {
        self.refresh
            .get()
            .map_or(Mode::Configured, |refresh| refresh.mode(name))
    }

    /// Close the reader and writer pools of the connection registered under `name`.
    ///
    /// Existing handles open new pools on their next query, and connections already checked out,
    /// such as an open transaction's, may finish. Read routing state doesn't change, including
    /// sticky writes and
    /// [`use_write_connection_when_reading`](AnyConnection::use_write_connection_when_reading). An
    /// unregistered name does nothing.
    pub fn disconnect(&self, name: &str) {
        if let Ok(entry) = self.entry(name) {
            entry.disconnect();
        }
    }

    /// Give later lookups of the connection new pools with the same configuration.
    ///
    /// Existing handles and transactions keep the old pools, which close once nothing uses them.
    /// Call [`disconnect`](Self::disconnect) first to close the old pools right away. Read routing
    /// state doesn't change. An unregistered name does nothing.
    pub fn purge(&self, name: &str) {
        let mode = self.mode(name);
        let old = {
            let mut registry = self.registry.lock().unwrap_or_else(PoisonError::into_inner);
            registry.connections.get_mut(name).map(|entry| {
                let fresh = Entry::new(
                    Some(entry.id),
                    entry.name.clone(),
                    entry.config.clone(),
                    self,
                    mode,
                    entry.d1.clone(),
                );
                std::mem::replace(entry, fresh)
            })
        };
        drop(old);
    }

    /// Unregister a connection, so later lookups of `name` fail. Existing handles and transactions
    /// keep working, and the connection's pools close once nothing uses them.
    pub fn remove_connection(&self, name: &str) {
        let old = self
            .registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .connections
            .remove(name);
        drop(old);
    }

    /// Close every pool this manager opened, permanently, and return a future that resolves once
    /// every connection checked out of them is returned.
    ///
    /// Closing starts when you call this method, even if you drop the future. Open transactions may
    /// finish, but no handle can acquire a connection afterward. Shutdown also closes pools that
    /// [`disconnect`](Self::disconnect) or [`purge`](Self::purge) replaced.
    ///
    /// The future waits for every checked-out connection, so don't await it while you hold one.
    /// When you call this yourself, bound the wait with a timeout.
    ///
    /// ```no_run
    /// # async fn example(manager: &laravel::db::DatabaseManager) {
    /// let closing = manager.shutdown();
    /// let _ = tokio::time::timeout(std::time::Duration::from_secs(5), closing).await;
    /// # }
    /// ```
    pub fn shutdown(&self) -> impl Future<Output = ()> + Send + use<> {
        self.lifecycle.shutdown()
    }
}

impl fmt::Debug for DatabaseManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (default, names) = {
            let registry = self.registry.lock().unwrap_or_else(PoisonError::into_inner);
            (
                registry.default.clone(),
                registry.connections.keys().cloned().collect::<Vec<_>>(),
            )
        };
        f.debug_struct("DatabaseManager")
            .field("default", &default)
            .field("connections", &names)
            .finish()
    }
}

/// Return the current application's [`DatabaseManager`].
///
/// # Panics
///
/// Panics outside an application context, or when the application has no database manager.
#[track_caller]
#[must_use]
pub fn manager() -> Inject<DatabaseManager> {
    crate::container::built("laravel::db::manager()")
}

/// Return a handle to the default connection, without opening it. Inside
/// [`using_connection`], this is the connection that call names.
///
/// # Errors
///
/// Returns an error when the default name isn't registered, or its driver's Cargo feature isn't
/// enabled.
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn default_connection() -> Result<AnyConnection> {
    manager().default_connection()
}

/// An empty query on the default connection, for `db::query!` without a connection. When the
/// default connection can't be resolved, running the query returns the error, so the macro works
/// in code that doesn't return a `Result`.
#[doc(hidden)]
#[track_caller]
pub fn __query_default_connection() -> neutral::AnyQuery<'static> {
    match default_connection() {
        Ok(connection) => connection.query(""),
        Err(error) => neutral::AnyQuery::Failed(error),
    }
}

/// Return a handle to the connection registered under `name`, without opening it.
///
/// ```no_run
/// # async fn example() -> laravel::Result<()> {
/// use laravel::db;
///
/// let reporting = db::connection("reporting")?;
/// let month = "2026-10";
///
/// let totals = db::query!(
///     reporting,
///     "SELECT region, SUM(total) FROM sales WHERE month = {month} GROUP BY region"
/// )
/// .select()
/// .await?;
/// # Ok(()) }
/// ```
///
/// # Errors
///
/// Returns an error when `name` isn't registered, or its driver's Cargo feature isn't enabled.
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn connection(name: &str) -> Result<AnyConnection> {
    manager().connection(name)
}

/// Return a handle to the default connection on the `SQLx` backend `DB`, without opening it.
///
/// ```no_run
/// # #[cfg(feature = "database-postgres")]
/// # async fn example() -> laravel::Result<()> {
/// use laravel::db::{self, sqlx::{Postgres, Row}};
///
/// let connection = db::default_connection_for::<Postgres>()?;
///
/// let rows = connection
///     .query("SELECT name FROM users WHERE tags @> $1")
///     .bind(vec!["beta"])
///     .select()
///     .await?;
///
/// for row in rows {
///     let name: String = row.try_get("name")?;
/// }
/// # Ok(()) }
/// ```
///
/// # Errors
///
/// Returns an error when the default name isn't registered, or the connection uses another
/// backend.
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn default_connection_for<DB: Backend>() -> Result<Connection<DB>> {
    default_connection()?.typed()
}

/// Return a handle to the connection registered under `name` on the `SQLx` backend `DB`, without
/// opening it. See [`default_connection_for`] for an example.
///
/// # Errors
///
/// Returns an error when `name` isn't registered, or the connection uses another backend.
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn connection_for<DB: Backend>(name: &str) -> Result<Connection<DB>> {
    connection(name)?.typed()
}

/// Begin a transaction on the default connection's writer, which you commit or roll back
/// yourself.
///
/// Dropping the transaction without committing it rolls it back. Prefer [`transaction`], which
/// commits and rolls back for you. See [`Transaction`] for how other queries join a transaction you
/// manage.
///
/// ```no_run
/// # async fn example() -> laravel::Result<()> {
/// use laravel::db;
///
/// let mut transaction = db::begin().await?;
///
/// db::query!(transaction, "INSERT INTO notes (body) VALUES ('Keep this note')")
///     .insert()
///     .await?;
///
/// transaction.commit().await?;
/// # Ok(()) }
/// ```
///
/// # Errors
///
/// Returns an error when the default connection can't be resolved, a writer connection can't be
/// acquired, or the database can't begin the transaction.
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn begin() -> impl Future<Output = Result<AnyTransaction<'static>>> {
    let connection = default_connection();
    async move { connection?.begin().await }
}

/// Run `callback` in a transaction on the default connection, returning the callback's value.
///
/// The transaction commits when the callback returns `Ok`, and rolls back when it returns an error.
/// Every query on the connection joins the transaction while the callback runs, including ones
/// that don't go through `tx`. Inside another transaction on the same connection, the callback
/// runs in a savepoint, so an error rolls back only its own writes.
///
/// The transaction runs one statement at a time, so queries started together with `join!` take
/// turns on its connection. While one `join!` branch runs a nested transaction, queries from the
/// other branches fail, because they would otherwise run inside its savepoint. When a query is
/// canceled before the database answers, such as by a timeout, it may or may not have run, so the
/// transaction rejects later queries and rolls back.
///
/// ```no_run
/// # async fn example() -> laravel::Result<()> {
/// use laravel::db;
///
/// let order_id = db::transaction(async |tx| {
///     let id = db::query!(tx, "INSERT INTO orders (total) VALUES (100) RETURNING id")
///         .insert_returning_id()
///         .await?;
///
///     db::query!(tx, "INSERT INTO audits (subject) VALUES ('order')").insert().await?;
///
///     Ok(id)
/// })
/// .await?;
/// # Ok(()) }
/// ```
///
/// # Errors
///
/// Returns the callback's error after rolling back. Also returns an error when the default
/// connection can't be resolved, the transaction can't begin, commit, or roll back, or
/// [`after_commit`] work fails after the commit. That last error is an [`AfterCommitError`], and
/// the data stays committed.
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn transaction<T, F>(callback: F) -> impl Future<Output = Result<T>>
where
    F: AsyncFnOnce(&mut AnyTransaction<'_>) -> Result<T>,
{
    let connection = default_connection();
    async move { connection?.transaction(callback).await }
}

/// Run `callback` in a transaction on the default connection, and run it again from the start
/// when the database cancels the transaction for a deadlock or serialization failure.
///
/// `attempts` counts the first attempt. Each attempt calls a fresh clone of `callback`, so the
/// closure must be `Clone`. See [`Connection::transaction_with_attempts`] for the errors that
/// retry.
///
/// ```no_run
/// # async fn example() -> laravel::Result<()> {
/// use laravel::db;
///
/// let id = 42_i64;
///
/// db::transaction_with_attempts(3, async |tx| {
///     db::query!(tx, "UPDATE accounts SET balance = balance + 1 WHERE id = {id}")
///         .update()
///         .await?;
///
///     Ok(())
/// })
/// .await?;
/// # Ok(()) }
/// ```
///
/// # Errors
///
/// Returns an error when `attempts` is 0, the default connection can't be resolved, an error
/// doesn't retry, or the last attempt fails.
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn transaction_with_attempts<T, F>(attempts: u32, callback: F) -> impl Future<Output = Result<T>>
where
    F: AsyncFnOnce(&mut AnyTransaction<'_>) -> Result<T> + Clone,
{
    let connection = default_connection();
    async move { connection?.transaction_with_attempts(attempts, callback).await }
}

/// Call `callback` after each successful query on every connection, including the begins, commits,
/// rollbacks, and savepoints of transactions.
///
/// The callback receives the query's [`QueryInfo`], which hides each bound value unless the query
/// bound it with `bind_visible`. Register listeners once, such as in a `booted` callback.
/// Listeners don't see native `SQLx` queries.
///
/// ```no_run
/// laravel::db::listen(|query| {
///     tracing::debug!(connection = %query.connection, sql = %query.sql, elapsed = ?query.elapsed);
/// });
/// ```
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn listen(callback: impl Fn(&QueryInfo) + Send + Sync + 'static) {
    manager().listen(callback);
}

/// Run `future` with `name` as its default connection.
///
/// Every query inside `future` that doesn't name a connection uses `name`, including queries from
/// the query builder and models. To learn which tasks inherit the override, see
/// [`DatabaseManager::using_connection`].
///
/// ```no_run
/// # async fn example() -> laravel::Result<()> {
/// use laravel::db;
///
/// db::using_connection("tenant_42", async {
///     let count = db::query!("SELECT COUNT(*) FROM projects").scalar::<i64>().await?;
///
///     Ok::<_, laravel::Error>(())
/// })
/// .await?;
/// # Ok(()) }
/// ```
///
/// # Panics
///
/// Panics outside an application context.
pub async fn using_connection<F: Future>(name: impl Into<String>, future: F) -> F::Output {
    manager().using_connection(name, future).await
}
