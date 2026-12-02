use futures_util::stream::BoxStream;
use futures_util::{StreamExt, TryStreamExt};

use crate::{Error, Result};

use super::super::{Query, sqlx};
use super::d1::D1Query;
use super::row::FromRow;
use super::{AnyRow, Decode, Value, temporal};

/// Maps a query's rows with [`FromRow`], and reports mapping errors at the query's call site.
///
/// It doesn't name the type the rows map into, so the code that fetches the rows compiles once
/// instead of once per type.
#[derive(Clone, Debug)]
pub(crate) struct RowReader {
    location: Option<&'static std::panic::Location<'static>>,
    connection: Option<std::sync::Arc<str>>,
}

impl RowReader {
    pub(crate) fn read<T: FromRow>(&self, row: &AnyRow) -> Result<T> {
        super::row::read(row, self.connection.as_ref()).map_err(|error| match self.location {
            Some(location) => error.at(location),
            None => error,
        })
    }
}

macro_rules! bind_unsigned {
    ($query:expr, $method:ident, $value:expr, MySql $(, $sql:expr)?) => {
        $query.$method($($sql,)? $value)
    };
    ($query:expr, $method:ident, $value:expr, $driver:ident $(, $sql:expr)?) => {
        $query.$method($($sql,)? $value.map(super::value::SignedInteger))
    };
}

macro_rules! bind_uuid {
    ($query:expr, $method:ident, $value:expr, Postgres $(, $sql:expr)?) => {
        $query.$method($($sql,)? $value)
    };
    ($query:expr, $method:ident, $value:expr, $driver:ident $(, $sql:expr)?) => {
        $query.$method($($sql,)? $value.map(|value| value.to_string()))
    };
}

/// Binds a vector as pgvector's type on PostgreSQL, and as MariaDB's packed little-endian floats
/// elsewhere. SQLite and MySQL have no vector columns, so the bytes reach a column that rejects
/// them.
macro_rules! bind_vector {
    ($query:expr, $method:ident, $value:expr, Postgres $(, $sql:expr)?) => {
        $query.$method($($sql,)? $value.map(super::value::PgVector))
    };
    ($query:expr, $method:ident, $value:expr, $driver:ident $(, $sql:expr)?) => {
        $query.$method($($sql,)? $value.map(|value| value.iter().flat_map(|component| component.to_le_bytes()).collect::<Vec<u8>>()))
    };
}

macro_rules! bind_decimal {
    ($query:expr, $method:ident, $value:expr, Sqlite $(, $sql:expr)?) => {
        $query.$method($($sql,)? $value.map(|value| value.to_string()))
    };
    ($query:expr, $method:ident, $value:expr, $driver:ident $(, $sql:expr)?) => {
        $query.$method(
            $($sql,)?
            $value.as_deref().map(crate::numeric::DecimalInternals::as_bigdecimal),
        )
    };
}

/// Binds `$text` on SQLite, which stores dates and times as text that Laravel formats itself, and
/// `$native` elsewhere.
macro_rules! bind_temporal {
    ($query:expr, $method:ident, Sqlite, $native:expr, $text:expr $(, $sql:expr)?) => {
        $query.$method($($sql,)? $text)
    };
    ($query:expr, $method:ident, $driver:ident, $native:expr, $text:expr $(, $sql:expr)?) => {
        $query.$method($($sql,)? $native)
    };
}

macro_rules! bind_value {
    ($query:expr, $method:ident, $value:expr, $driver:ident $(, $sql:expr)?) => {{
        let precision = $query.time_precision();
        match $value {
            Value::Boolean(value) => $query.$method($($sql,)? value),
            Value::SmallInteger(value) => $query.$method($($sql,)? value),
            Value::Integer(value) => $query.$method($($sql,)? value),
            Value::BigInteger(value) => $query.$method($($sql,)? value),
            Value::UnsignedInteger(value) => bind_unsigned!($query, $method, value, $driver $(, $sql)?),
            Value::Real(value) => $query.$method($($sql,)? value),
            Value::Double(value) => $query.$method($($sql,)? value),
            Value::Text(value) => $query.$method($($sql,)? value.as_deref()),
            Value::Binary(value) => $query.$method($($sql,)? value.as_deref()),
            Value::Date(value) => bind_temporal!(
                $query, $method, $driver,
                value.map(temporal::date),
                value.map(temporal::sqlite::date)
                $(, $sql)?
            ),
            Value::Time(value) => bind_temporal!(
                $query, $method, $driver,
                value.map(|value| temporal::time(value, precision)),
                value.map(|value| temporal::sqlite::time(value, precision))
                $(, $sql)?
            ),
            Value::DateTime(value) => bind_temporal!(
                $query, $method, $driver,
                value.map(|value| temporal::datetime(value, precision)),
                value.map(|value| temporal::sqlite::datetime(value, precision))
                $(, $sql)?
            ),
            Value::Timestamp(value) => bind_temporal!(
                $query, $method, $driver,
                value.map(|value| temporal::timestamp(value, precision)),
                value.map(|value| temporal::sqlite::timestamp(value, precision))
                $(, $sql)?
            ),
            Value::Decimal(value) => bind_decimal!($query, $method, value, $driver $(, $sql)?),
            Value::Json(value) => $query.$method($($sql,)? value.map(sqlx::types::Json)),
            Value::Uuid(value) => bind_uuid!($query, $method, value, $driver $(, $sql)?),
            Value::Ulid(value) => $query.$method($($sql,)? value.map(|value| value.to_string())),
            // A query builder writes vectors with each database's vector syntax, so only raw SQL
            // binds one.
            Value::Vector(value) => bind_vector!($query, $method, value, $driver $(, $sql)?),
        }
    }};
}

macro_rules! d1_bind {
    ($query:expr, bind, $value:expr) => {
        $query.bind($value, false).into()
    };
    ($query:expr, bind_visible, $value:expr) => {
        $query.bind($value, true).into()
    };
    ($query:expr, __bind_template, $value:expr, $sql:expr) => {{
        $sql.push('?');
        $query.bind($value, false).into()
    }};
}

macro_rules! bind_query {
    ($query:expr, $method:ident, $value:expr $(, $sql:expr)?) => {
        match $query {
            AnyQuery::D1(query) => d1_bind!(query, $method, $value $(, $sql)?),
            #[cfg(feature = "database-postgres")]
            AnyQuery::Postgres(query) => bind_value!(query, $method, $value, Postgres $(, $sql)?).into(),
            #[cfg(feature = "database-mysql")]
            AnyQuery::MySql(query) => bind_value!(query, $method, $value, MySql $(, $sql)?).into(),
            #[cfg(feature = "database-sqlite")]
            AnyQuery::Sqlite(query) => bind_value!(query, $method, $value, Sqlite $(, $sql)?).into(),
            AnyQuery::Failed(error) => AnyQuery::Failed(error),
        }
    };
}

/// A raw SQL query on a connection of any enabled backend, from [`db::query!`](crate::db::query!) or
/// [`AnyConnection::query`](crate::db::AnyConnection::query).
///
/// Nothing runs until you call one of the methods that execute it. Reads, such as
/// [`select`](Self::select), go to a read replica when the connection has one, unless a transaction,
/// a sticky write, or [`use_write_connection`](Self::use_write_connection) sends them to the writer.
/// Writes, such as [`insert`](Self::insert), and every `_returning` method use the writer.
#[derive(Debug)]
#[must_use = "a query does nothing until it is executed"]
#[non_exhaustive]
pub enum AnyQuery<'c> {
    /// A Cloudflare D1 query.
    D1(D1Query),
    /// A managed PostgreSQL query.
    #[cfg(feature = "database-postgres")]
    Postgres(Query<'c, sqlx::Postgres>),
    /// A managed MySQL query.
    #[cfg(feature = "database-mysql")]
    MySql(Query<'c, sqlx::MySql>),
    /// A managed SQLite query.
    #[cfg(feature = "database-sqlite")]
    Sqlite(Query<'c, sqlx::Sqlite>),
    /// A query without a connection, such as `db::query!` on an undefined default connection.
    /// Running it returns the error.
    #[doc(hidden)]
    Failed(Error),
}

native_from!(
    AnyQuery<'c>,
    Query<'c, sqlx::Postgres>,
    Query<'c, sqlx::MySql>,
    Query<'c, sqlx::Sqlite>
);

impl<'c> AnyQuery<'c> {
    /// Bind `value` to the next placeholder.
    ///
    /// This method encodes the value right away, so the query doesn't keep borrowing it. Query
    /// listeners see the value's type but not the value itself.
    pub fn bind<'a>(self, value: impl Into<Value<'a>>) -> Self {
        let value = value.into();
        bind_query!(self, bind, value)
    }

    /// Bind `value` to the next placeholder, and show its value to query listeners and in errors.
    /// Never use this for passwords, tokens, or other secrets.
    pub fn bind_visible<'a>(self, value: impl Into<Value<'a>>) -> Self {
        let value = value.into();
        bind_query!(self, bind_visible, value)
    }

    #[doc(hidden)]
    pub fn __bind_template<'a>(self, sql: &mut String, value: impl Into<Value<'a>>) -> Self {
        let value = value.into();
        bind_query!(self, __bind_template, value, sql)
    }

    #[doc(hidden)]
    pub fn __finish_template(self, sql: impl sqlx::SqlSafeStr, empty_list: bool) -> Self {
        dispatch!(self, AnyQuery, query => query.__finish_template(sql, empty_list).into(), error => AnyQuery::Failed(error))
    }

    /// Report this query's diagnostics and errors at `location`, for a query the framework builds for the application.
    pub(crate) fn at(self, location: &'static std::panic::Location<'static>) -> Self {
        dispatch!(self, AnyQuery, query => query.at(location).into(), error => AnyQuery::Failed(error))
    }

    /// Map rows with [`FromRow`], reporting mapping errors at the query's call site instead of inside the mapping code.
    pub(crate) fn row_mapper<T: FromRow>(&self) -> impl Fn(&AnyRow) -> Result<T> + Send + use<T> {
        let reader = self.row_reader();
        move |row| reader.read(row)
    }

    /// What maps this query's rows, for code that fetches rows without naming their type.
    pub(crate) fn row_reader(&self) -> RowReader {
        RowReader {
            location: dispatch!(self, AnyQuery, query => Some(query.location()), _error => None),
            connection: dispatch!(self, AnyQuery, query => Some(query.connection_name()), _error => None),
        }
    }

    /// Run this query on the writer, such as a `SELECT ... FOR UPDATE`. Writes and queries in a
    /// transaction always use the writer.
    pub fn use_write_connection(self) -> Self {
        dispatch!(self, AnyQuery, query => query.use_write_connection().into(), error => AnyQuery::Failed(error))
    }

    /// Run the query once more when the connection is lost while it runs. See
    /// [`Query::retry_on_lost_connection`](crate::db::Query::retry_on_lost_connection).
    pub fn retry_on_lost_connection(self) -> Self {
        dispatch!(self, AnyQuery, query => query.retry_on_lost_connection().into(), error => AnyQuery::Failed(error))
    }

    /// Run the query as a read and return every row.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the query
    /// fails.
    pub async fn select(self) -> Result<Vec<AnyRow>> {
        dispatch!(self, AnyQuery, query => query.select().await.map(|rows| rows.into_iter().map(Into::into).collect()), error => Err(error))
    }

    pub(crate) async fn column_names(self) -> Result<Vec<String>> {
        dispatch!(self, AnyQuery, query => query.column_names().await, error => Err(error))
    }

    /// Run the query as a read and return its first row, or `None` when it returns no rows.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the query
    /// fails.
    pub async fn select_one(self) -> Result<Option<AnyRow>> {
        dispatch!(self, AnyQuery, query => query.select_one().await.map(|row| row.map(Into::into)), error => Err(error))
    }

    /// Run the query as a read and map every row into `T`.
    ///
    /// ```no_run
    /// # async fn example(connection: laravel::db::AnyConnection) -> laravel::Result<()> {
    /// #[derive(laravel::db::FromRow)]
    /// struct User { id: i64, name: String }
    ///
    /// let users = connection.query("SELECT id, name FROM users").select_as::<User>().await?;
    /// let ids = connection.query("SELECT id FROM users").select_as::<i64>().await?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns the query's error, or the first row that fails to map.
    pub async fn select_as<T: FromRow>(self) -> Result<Vec<T>> {
        let map = self.row_mapper::<T>();
        self.select().await?.iter().map(&map).collect()
    }

    /// Run the query as a read and map its first row into `T`, or return `None` when it returns no
    /// rows. See [`Self::select_as`] for an example.
    ///
    /// # Errors
    ///
    /// Returns the query's error, or the row's mapping error.
    pub async fn select_one_as<T: FromRow>(self) -> Result<Option<T>> {
        let map = self.row_mapper::<T>();
        self.select_one().await?.as_ref().map(&map).transpose()
    }

    /// Run the query as a read and return its first row's only column, or `None` when it returns no
    /// rows. Read a column that can be NULL as `Option<T>`, so `Some(None)` is a NULL.
    ///
    /// ```no_run
    /// # async fn example() -> laravel::Result<()> {
    /// let count = laravel::db::query!("SELECT COUNT(*) FROM users").scalar::<i64>().await?.unwrap_or(0);
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns the query's error, or an error when the row has more than one column or its value
    /// doesn't decode as `T`.
    pub async fn scalar<T: Decode>(self) -> Result<Option<T>> {
        self.select_one_as().await
    }

    /// Run a statement on the writer, such as DDL, and return its result.
    ///
    /// The statement counts as a write for sticky reads, even when it changes no rows. See
    /// [`Query::statement`](crate::db::Query::statement).
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the
    /// statement fails.
    pub async fn statement(self) -> Result<AnyQueryResult> {
        dispatch!(self, AnyQuery, query => query.statement().await.map(Into::into), error => Err(error))
    }

    /// Run an insert on the writer and return its result, which holds the affected-row count and,
    /// on MySQL and SQLite, the last inserted ID.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the insert
    /// fails.
    pub async fn insert(self) -> Result<AnyQueryResult> {
        dispatch!(self, AnyQuery, query => query.insert().await.map(Into::into), error => Err(error))
    }

    /// Run an insert on the writer and return the first row its `RETURNING` clause returns, or `None`.
    ///
    /// Write the `RETURNING` clause yourself. PostgreSQL, SQLite, and MariaDB support it, and MySQL
    /// doesn't.
    ///
    /// ```no_run
    /// # async fn example() -> laravel::Result<()> {
    /// let name = "Taylor";
    ///
    /// let user = laravel::db::query!("INSERT INTO users (name) VALUES ({name}) RETURNING id, name")
    ///     .insert_returning()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the insert
    /// fails, such as on a database without `RETURNING`.
    pub async fn insert_returning(self) -> Result<Option<AnyRow>> {
        dispatch!(self, AnyQuery, query => query.insert_returning().await.map(|row| row.map(Into::into)), error => Err(error))
    }

    /// Run an insert on the writer and return every row its `RETURNING` clause returns. See
    /// [`Self::insert_returning`].
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the insert
    /// fails.
    pub async fn insert_returning_all(self) -> Result<Vec<AnyRow>> {
        dispatch!(self, AnyQuery, query => query.insert_returning_all().await.map(|rows| rows.into_iter().map(Into::into).collect()), error => Err(error))
    }

    /// Run an insert on the writer and map the first row its `RETURNING` clause returns into `T`, or
    /// return `None`.
    ///
    /// Mapping happens after the insert, so a mapping error doesn't undo it. Run the insert in a
    /// transaction when a failure must roll it back.
    ///
    /// ```no_run
    /// # async fn example() -> laravel::Result<()> {
    /// use laravel::db;
    ///
    /// #[derive(db::FromRow)]
    /// struct User { id: i64, name: String }
    ///
    /// let name = "Taylor";
    ///
    /// let user = db::query!("INSERT INTO users (name) VALUES ({name}) RETURNING id, name")
    ///     .insert_returning_as::<User>()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns the insert's error, or the row's mapping error.
    pub async fn insert_returning_as<T: FromRow>(self) -> Result<Option<T>> {
        let map = self.row_mapper::<T>();
        self.insert_returning().await?.as_ref().map(&map).transpose()
    }

    /// Run an insert on the writer and map every row its `RETURNING` clause returns into `T`. See
    /// [`Self::insert_returning_as`].
    ///
    /// # Errors
    ///
    /// Returns the insert's error, or the first row that fails to map, after the insert ran.
    pub async fn insert_returning_all_as<T: FromRow>(self) -> Result<Vec<T>> {
        let map = self.row_mapper::<T>();
        self.insert_returning_all().await?.iter().map(&map).collect()
    }

    /// Run an update on the writer and return the first row its `RETURNING` clause returns, or
    /// `None`. The update runs to completion, and this method discards the other returned rows.
    ///
    /// Write the `RETURNING` clause yourself. PostgreSQL and SQLite support it on updates. The
    /// update counts as a write for sticky reads only when it changes a row.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the update
    /// fails, such as on a database without `RETURNING`.
    pub async fn update_returning(self) -> Result<Option<AnyRow>> {
        dispatch!(self, AnyQuery, query => query.update_returning().await.map(|row| row.map(Into::into)), error => Err(error))
    }

    /// Run an update on the writer and return every row its `RETURNING` clause returns. See
    /// [`Self::update_returning`].
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the update
    /// fails.
    pub async fn update_returning_all(self) -> Result<Vec<AnyRow>> {
        dispatch!(self, AnyQuery, query => query.update_returning_all().await.map(|rows| rows.into_iter().map(Into::into).collect()), error => Err(error))
    }

    /// Run an update on the writer and map the first row its `RETURNING` clause returns into `T`, or
    /// return `None`. See [`Self::update_returning`].
    ///
    /// # Errors
    ///
    /// Returns the update's error, or the row's mapping error. A mapping error doesn't undo the
    /// update.
    pub async fn update_returning_as<T: FromRow>(self) -> Result<Option<T>> {
        let map = self.row_mapper::<T>();
        self.update_returning().await?.as_ref().map(&map).transpose()
    }

    /// Run an update on the writer and map every row its `RETURNING` clause returns into `T`. See
    /// [`Self::update_returning`].
    ///
    /// # Errors
    ///
    /// Returns the update's error, or the first row that fails to map, after the update ran.
    pub async fn update_returning_all_as<T: FromRow>(self) -> Result<Vec<T>> {
        let map = self.row_mapper::<T>();
        self.update_returning_all().await?.iter().map(&map).collect()
    }

    /// Run a delete on the writer and return the first row its `RETURNING` clause returns, or `None`.
    /// PostgreSQL, SQLite, and MariaDB support `RETURNING` on deletes. The delete counts as a write
    /// for sticky reads only when it removes a row.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the delete
    /// fails, such as on a database without `RETURNING`.
    pub async fn delete_returning(self) -> Result<Option<AnyRow>> {
        dispatch!(self, AnyQuery, query => query.delete_returning().await.map(|row| row.map(Into::into)), error => Err(error))
    }

    /// Run a delete on the writer and return every row its `RETURNING` clause returns. See
    /// [`Self::delete_returning`].
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the delete
    /// fails.
    pub async fn delete_returning_all(self) -> Result<Vec<AnyRow>> {
        dispatch!(self, AnyQuery, query => query.delete_returning_all().await.map(|rows| rows.into_iter().map(Into::into).collect()), error => Err(error))
    }

    /// Run a delete on the writer and map the first row its `RETURNING` clause returns into `T`, or
    /// return `None`. See [`Self::delete_returning`].
    ///
    /// # Errors
    ///
    /// Returns the delete's error, or the row's mapping error. A mapping error doesn't undo the
    /// delete.
    pub async fn delete_returning_as<T: FromRow>(self) -> Result<Option<T>> {
        let map = self.row_mapper::<T>();
        self.delete_returning().await?.as_ref().map(&map).transpose()
    }

    /// Run a delete on the writer and map every row its `RETURNING` clause returns into `T`. See
    /// [`Self::delete_returning`].
    ///
    /// # Errors
    ///
    /// Returns the delete's error, or the first row that fails to map, after the delete ran.
    pub async fn delete_returning_all_as<T: FromRow>(self) -> Result<Vec<T>> {
        let map = self.row_mapper::<T>();
        self.delete_returning_all().await?.iter().map(&map).collect()
    }

    /// Run an insert on the writer and return the integer ID of the row it created.
    ///
    /// On PostgreSQL and SQLite, add `RETURNING id` with exactly one integer column. On MySQL and
    /// MariaDB, leave it off, and the ID comes from the auto-increment column. `None` means the insert
    /// returned no row, or MySQL generated no ID. For UUIDs, other key types, or several columns, use
    /// [`Self::insert_returning`].
    ///
    /// ```no_run
    /// # async fn example() -> laravel::Result<()> {
    /// let name = "Taylor";
    ///
    /// let id = laravel::db::query!("INSERT INTO users (name) VALUES ({name}) RETURNING id")
    ///     .insert_returning_id()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns the insert's error, or an error when it returns more than one column, a NULL or
    /// non-integer ID, or a MySQL ID above `i64::MAX`.
    pub async fn insert_returning_id(self) -> Result<Option<i64>> {
        dispatch!(self, AnyQuery, query => query.insert_returning_id().await, error => Err(error))
    }

    /// Run an update on the writer and return the number of rows it affected. It counts as a write
    /// for sticky reads only when that number is above 0.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the update
    /// fails.
    pub async fn update(self) -> Result<u64> {
        dispatch!(self, AnyQuery, query => query.update().await, error => Err(error))
    }

    /// Run a delete on the writer and return the number of rows it removed. It counts as a write for
    /// sticky reads only when that number is above 0.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the delete
    /// fails.
    pub async fn delete(self) -> Result<u64> {
        dispatch!(self, AnyQuery, query => query.delete().await, error => Err(error))
    }

    /// Run SQL on the writer without preparing it, such as several statements separated by
    /// semicolons. The query can't have bindings.
    ///
    /// # Errors
    ///
    /// Returns an error when the query has bindings, a connection can't be acquired, or the SQL
    /// fails.
    pub async fn unprepared(self) -> Result<AnyQueryResult> {
        dispatch!(self, AnyQuery, query => query.unprepared().await.map(Into::into), error => Err(error))
    }

    /// Run the query as a read and return every result set, such as from a stored procedure that
    /// returns several. It doesn't count as a write for sticky reads, so call
    /// [`use_write_connection`](Self::use_write_connection) first for a procedure that writes.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the query
    /// fails.
    pub async fn select_result_sets(self) -> Result<Vec<AnyResultSet>> {
        dispatch!(self, AnyQuery, query => query.select_result_sets().await.map(|sets| sets.into_iter().map(|set| AnyResultSet {
            rows: set.rows.into_iter().map(Into::into).collect(),
            result: set.result.into(),
        }).collect()), error => Err(error))
    }

    /// Run the query as a read and return a stream of its rows, read as you poll it. See
    /// [`Query::cursor`](crate::db::Query::cursor) for how it holds its connection. The stream yields
    /// an error once and then ends.
    pub fn cursor(self) -> BoxStream<'c, Result<AnyRow>> {
        dispatch!(self, AnyQuery, query => query.cursor().map_ok(AnyRow::from).boxed(), error => futures_util::stream::once(async move { Err(error) }).boxed())
    }

    /// Run the query as a read and return a stream of its rows mapped into `T`. The stream ends after
    /// its first query or mapping error. See [`Self::cursor`].
    pub fn cursor_as<T: FromRow + Send + 'c>(self) -> BoxStream<'c, Result<T>> {
        let map = self.row_mapper::<T>();
        let mut cursor = self.cursor();
        Box::pin(async_stream::try_stream! {
            while let Some(row) = cursor.try_next().await? {
                yield map(&row)?;
            }
        })
    }

    /// Run the query as a read and call `callback` on each row in turn, without loading every row
    /// into memory. The query holds its connection while the callback runs.
    ///
    /// ```no_run
    /// # async fn example() -> laravel::Result<()> {
    /// laravel::db::query!("SELECT email FROM subscribers")
    ///     .each(async |row| {
    ///         let email: String = row.try_get("email")?;
    ///
    ///         Ok(())
    ///     })
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Stops at the first query, decoding, or callback error and returns it.
    pub async fn each<F, Fut>(self, mut callback: F) -> Result<()>
    where
        F: FnMut(AnyRow) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let mut cursor = self.cursor();
        while let Some(row) = cursor.try_next().await? {
            callback(row).await?;
        }

        Ok(())
    }
}

/// The result of a write on a connection of any enabled backend: its affected-row count and last
/// inserted ID.
#[derive(Debug)]
#[non_exhaustive]
pub enum AnyQueryResult {
    /// Cloudflare D1 completion metadata.
    D1(sqlx_core::any::AnyQueryResult),
    /// PostgreSQL completion metadata.
    #[cfg(feature = "database-postgres")]
    Postgres(sqlx::postgres::PgQueryResult),
    /// MySQL completion metadata.
    #[cfg(feature = "database-mysql")]
    MySql(sqlx::mysql::MySqlQueryResult),
    /// SQLite completion metadata.
    #[cfg(feature = "database-sqlite")]
    Sqlite(sqlx::sqlite::SqliteQueryResult),
}

native_from!(
    AnyQueryResult,
    sqlx::postgres::PgQueryResult,
    sqlx::mysql::MySqlQueryResult,
    sqlx::sqlite::SqliteQueryResult
);

impl AnyQueryResult {
    /// Return the number of rows the statement affected, as the database reports it.
    #[must_use]
    pub fn rows_affected(&self) -> u64 {
        dispatch!(self, AnyQueryResult, result => result.rows_affected())
    }

    /// Return the ID of the last row an insert created. Read it only from an insert's result.
    ///
    /// PostgreSQL returns `None`, so use `RETURNING` there. MySQL returns `None` when the insert
    /// generated no ID. SQLite returns the connection's last inserted rowid, even when this statement
    /// inserted nothing.
    ///
    /// # Errors
    ///
    /// Returns an error for a MySQL ID above `i64::MAX`. Match the `MySql` variant to read it.
    pub fn last_insert_id(&self) -> Result<Option<i64>> {
        match self {
            Self::D1(result) => Ok(result.last_insert_id()),
            #[cfg(feature = "database-postgres")]
            Self::Postgres(result) => <sqlx::Postgres as super::super::Backend>::last_insert_id(result),
            #[cfg(feature = "database-mysql")]
            Self::MySql(result) => <sqlx::MySql as super::super::Backend>::last_insert_id(result),
            #[cfg(feature = "database-sqlite")]
            Self::Sqlite(result) => <sqlx::Sqlite as super::super::Backend>::last_insert_id(result),
        }
    }
}

/// One result set from [`AnyQuery::select_result_sets`], including sets with no rows.
#[derive(Debug)]
#[non_exhaustive]
pub struct AnyResultSet {
    /// The set's rows.
    pub rows: Vec<AnyRow>,
    /// The set's affected-row count and last inserted ID.
    pub result: AnyQueryResult,
}
