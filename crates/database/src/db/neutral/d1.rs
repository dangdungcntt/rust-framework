use std::fmt;
use std::future::Future;
use std::panic::Location;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use futures_util::stream::{self, BoxStream, StreamExt, TryStreamExt};
use serde_json::{Map, Value as Json};
use sqlx::{Row as _, SqlSafeStr, SqlStr, Value as _};
use sqlx_core::any::{
    AnyColumn, AnyQueryResult as Metadata, AnyRow as SqlxRow, AnyTypeInfo, AnyTypeInfoKind, AnyValue, AnyValueKind,
};

use crate::config::database::ConnectionConfig;
use crate::{Error, Result};

use super::super::{Backend, Binding, Connection, Entry, Literal, QueryInfo, literal};
use super::{AnyConnection, AnyQuery, AnyQueryResult, AnyRow, AnyTransaction, Driver, Value};

impl From<D1Connection> for AnyConnection {
    fn from(connection: D1Connection) -> Self {
        Self::D1(connection)
    }
}

impl From<D1Query> for AnyQuery<'_> {
    fn from(query: D1Query) -> Self {
        Self::D1(query)
    }
}

impl From<D1Row> for AnyRow {
    fn from(row: D1Row) -> Self {
        Self::D1(row)
    }
}

impl From<Metadata> for AnyQueryResult {
    fn from(metadata: Metadata) -> Self {
        Self::D1(metadata)
    }
}

/// The pending result of a D1 statement.
pub type D1Future<'a> = Pin<Box<dyn Future<Output = Result<D1Result>> + Send + 'a>>;

/// The transport for a D1 connection. Each call runs one statement with positional parameters.
pub trait D1Executor: Send + Sync + 'static {
    fn execute(&self, sql: SqlStr, parameters: Vec<Value<'static>>) -> D1Future<'_>;
}

/// The result of a statement sent through the D1 transport.
#[derive(Default)]
pub struct D1Result {
    pub rows: Vec<Map<String, Json>>,
    pub rows_affected: Option<u64>,
    pub last_insert_id: Option<i64>,
}

impl fmt::Debug for D1Result {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("D1Result")
            .field("row_count", &self.rows.len())
            .field("rows_affected", &self.rows_affected)
            .field("last_insert_id", &self.last_insert_id)
            .finish()
    }
}

/// A managed HTTP connection to Cloudflare D1.
#[derive(Clone)]
pub struct D1Connection {
    pub(in crate::db) entry: Arc<Entry>,
}

impl fmt::Debug for D1Connection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("D1Connection").field("name", &self.name()).finish()
    }
}

impl D1Connection {
    pub(super) fn outside_transaction(self) -> Self {
        self
    }

    pub(super) fn in_transaction(&self) -> bool {
        false
    }

    pub(super) fn name(&self) -> &str {
        &self.entry.name
    }

    pub(super) fn driver(&self) -> Driver {
        Driver::Sqlite
    }

    pub(super) const fn driver_name(&self) -> &'static str {
        "D1"
    }

    pub(super) fn configuration(&self) -> &ConnectionConfig {
        &self.entry.config
    }

    pub(super) fn retyped<DB: Backend>(&self) -> Result<Connection<DB>> {
        Err(crate::error::fail(
            "D1 is an HTTP connection and has no typed SQLx pool",
        ))
    }

    #[track_caller]
    pub(super) fn query(&self, sql: impl SqlSafeStr) -> D1Query {
        D1Query {
            entry: Arc::clone(&self.entry),
            sql: sql.into_sql_str(),
            parameters: Vec::new(),
            bindings: Vec::new(),
            empty_list: false,
            location: Location::caller(),
        }
    }

    pub(super) async fn begin(&self) -> Result<AnyTransaction<'static>> {
        Err(crate::error::fail("D1 does not support interactive transactions"))
    }

    pub(super) fn retry_policy(&self, attempts: u32) -> (u32, fn(&Error) -> bool) {
        (attempts, |_| false)
    }

    pub(super) fn use_write_connection_when_reading(&self, _value: bool) {}

    pub(super) fn has_modified_records(&self) -> bool {
        self.entry
            .routing()
            .is_some_and(|state| state.modified.load(Ordering::Acquire))
    }

    pub(super) fn set_record_modification_state(&self, value: bool) {
        if let Some(state) = self.entry.routing() {
            state.modified.store(value, Ordering::Release);
        }
    }

    pub(super) fn disconnect(&self) {}

    pub(super) async fn close(&self) {}

    pub(super) async fn server_version(&self) -> Result<String> {
        self.query("select sqlite_version() as version")
            .select_one()
            .await?
            .ok_or_else(|| crate::error::fail("D1 returned no SQLite version"))?
            .try_get(0)
            .map_err(Into::into)
    }

    pub(super) fn escape<'a>(&self, value: impl Into<Literal<'a>>) -> Result<SqlStr> {
        literal::escape(Driver::Sqlite, value.into())
    }

    pub(super) fn listen(&self, callback: impl Fn(&QueryInfo) + Send + Sync + 'static) {
        self.entry.diagnostics.listen(callback);
    }

    pub(super) fn before_executing(&self, callback: impl Fn(&QueryInfo) -> Result<()> + Send + Sync + 'static) {
        self.entry.diagnostics.before(callback);
    }

    pub(super) fn before_starting_transaction(
        &self,
        callback: impl Fn(&str, usize) -> Result<()> + Send + Sync + 'static,
    ) {
        self.entry.diagnostics.before_transaction(callback);
    }
}

/// A statement prepared for D1.
pub struct D1Query {
    entry: Arc<Entry>,
    sql: SqlStr,
    parameters: Vec<Value<'static>>,
    bindings: Vec<Binding>,
    empty_list: bool,
    location: &'static Location<'static>,
}

impl fmt::Debug for D1Query {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("D1Query")
            .field("connection", &self.connection_name())
            .field("sql", &self.sql)
            .field("parameter_count", &self.parameters.len())
            .finish()
    }
}

impl D1Query {
    pub(super) fn bind(mut self, value: Value<'_>, visible: bool) -> Self {
        self.bindings.push(Binding {
            type_name: std::any::type_name::<Value<'_>>(),
            value: visible.then(|| format!("{value:?}")),
        });
        self.parameters.push(value.into_owned());
        self
    }

    pub(super) fn __finish_template(mut self, sql: impl SqlSafeStr, empty_list: bool) -> Self {
        self.sql = sql.into_sql_str();
        self.empty_list = empty_list;
        self
    }

    pub(super) fn at(mut self, location: &'static Location<'static>) -> Self {
        self.location = location;
        self
    }

    pub(super) fn location(&self) -> &'static Location<'static> {
        self.location
    }

    pub(super) fn connection_name(&self) -> Arc<str> {
        self.entry.name.as_str().into()
    }

    pub(super) fn use_write_connection(self) -> Self {
        self
    }

    pub(super) fn retry_on_lost_connection(self) -> Self {
        self
    }

    async fn run(self, read: bool) -> Result<RemoteRows> {
        if self.empty_list {
            return Err(crate::error::fail("SQL expansion requires at least one value or row").at(self.location));
        }
        let mut info = QueryInfo {
            connection: self.entry.name.clone(),
            driver: Driver::Sqlite,
            sql: self.sql.as_str().to_owned(),
            bindings: self.bindings,
            read,
            joined_transaction: false,
            elapsed: Default::default(),
            location: self.location,
        };
        self.entry.before_query(&info).map_err(|error| info.locate(error))?;
        let started = Instant::now();
        let result = self
            .entry
            .d1
            .as_ref()
            .expect("D1 transport is registered")
            .execute(self.sql, self.parameters)
            .await
            .map_err(|error| info.locate(error))?;
        info.elapsed = started.elapsed().into();
        if !read
            && (result.rows_affected.is_some_and(|count| count > 0) || !result.rows.is_empty())
            && let Some(state) = self.entry.routing()
        {
            state.mark_modified(true);
        }
        self.entry.record_query(&info);
        let rows = result.rows.into_iter().map(D1Row::new).collect::<Result<_>>()?;
        let has_write_count = result.rows_affected.is_some();
        Ok(RemoteRows {
            has_write_count,
            rows,
            result: Metadata {
                rows_affected: result.rows_affected.unwrap_or_default(),
                last_insert_id: result.last_insert_id,
            },
        })
    }

    pub(super) async fn select(self) -> Result<Vec<D1Row>> {
        self.run(true).await.map(|result| result.rows)
    }

    pub(super) async fn select_one(self) -> Result<Option<D1Row>> {
        self.select().await.map(|rows| rows.into_iter().next())
    }

    pub(super) async fn column_names(self) -> Result<Vec<String>> {
        self.select_one()
            .await?
            .map(|row| {
                use sqlx::Column as _;
                row.columns().iter().map(|column| column.name().to_owned()).collect()
            })
            .ok_or_else(|| crate::error::fail("D1 cannot describe the columns of an empty result"))
    }

    pub(super) async fn statement(self) -> Result<Metadata> {
        let result = self.run(false).await?;
        if !result.has_write_count {
            return Err(crate::error::fail("D1 response is missing the affected row count"));
        }
        Ok(result.result)
    }

    pub(super) async fn insert(self) -> Result<Metadata> {
        self.statement().await
    }

    pub(super) async fn update(self) -> Result<u64> {
        self.statement().await.map(|result| result.rows_affected())
    }

    pub(super) async fn delete(self) -> Result<u64> {
        self.update().await
    }

    pub(super) async fn unprepared(self) -> Result<Metadata> {
        self.statement().await
    }

    pub(super) async fn insert_returning_id(self) -> Result<Option<i64>> {
        self.insert_returning()
            .await?
            .map(|row| row.try_get(0).map_err(Into::into))
            .transpose()
    }

    pub(super) async fn select_result_sets(self) -> Result<Vec<RemoteRows>> {
        Ok(vec![self.run(true).await?])
    }

    pub(super) fn cursor(self) -> BoxStream<'static, Result<D1Row>> {
        stream::once(async move { self.select().await.map(|rows| stream::iter(rows.into_iter().map(Ok))) })
            .try_flatten()
            .boxed()
    }
}

macro_rules! writes {
    ($(($one:ident, $all:ident)),+ $(,)?) => {
        impl D1Query {
            $(
                pub(super) async fn $one(self) -> Result<Option<D1Row>> {
                    self.$all().await.map(|rows| rows.into_iter().next())
                }

                pub(super) async fn $all(self) -> Result<Vec<D1Row>> {
                    self.run(false).await.map(|result| result.rows)
                }
            )+
        }
    };
}

writes!(
    (insert_returning, insert_returning_all),
    (update_returning, update_returning_all),
    (delete_returning, delete_returning_all),
);

pub(super) struct RemoteRows {
    has_write_count: bool,
    pub rows: Vec<D1Row>,
    pub result: Metadata,
}

/// A row from the D1 HTTP response.
pub struct D1Row(SqlxRow);

impl fmt::Debug for D1Row {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("D1Row")
            .field("columns", &self.0.columns)
            .finish_non_exhaustive()
    }
}

impl std::ops::Deref for D1Row {
    type Target = SqlxRow;

    fn deref(&self) -> &SqlxRow {
        &self.0
    }
}

impl D1Row {
    fn new(columns: Map<String, Json>) -> Result<Self> {
        let mut row = SqlxRow {
            column_names: Arc::default(),
            columns: Vec::with_capacity(columns.len()),
            values: Vec::with_capacity(columns.len()),
        };
        let names = Arc::get_mut(&mut row.column_names).expect("new column map");
        for (ordinal, (name, value)) in columns.into_iter().enumerate() {
            let value = AnyValue {
                kind: match value {
                    Json::Null => AnyValueKind::Null(AnyTypeInfoKind::Null),
                    Json::Bool(value) => AnyValueKind::Bool(value),
                    Json::Number(value) if value.is_i64() => {
                        AnyValueKind::BigInt(value.as_i64().expect("signed integer"))
                    }
                    Json::Number(value) => {
                        AnyValueKind::Double(value.as_f64().ok_or_else(|| crate::error::fail("invalid D1 number"))?)
                    }
                    Json::String(value) => AnyValueKind::Text(Arc::new(value)),
                    Json::Array(bytes) => AnyValueKind::Blob(Arc::new(
                        bytes
                            .into_iter()
                            .map(|byte| {
                                byte.as_u64()
                                    .and_then(|value| u8::try_from(value).ok())
                                    .ok_or_else(|| crate::error::fail("invalid D1 blob"))
                            })
                            .collect::<Result<_>>()?,
                    )),
                    Json::Object(_) => return Err(crate::error::fail("invalid D1 result column")),
                },
            };
            let name: sqlx_core::ext::ustr::UStr = name.into();
            names.insert(name.clone(), ordinal);
            row.columns.push(AnyColumn {
                name,
                ordinal,
                type_info: AnyTypeInfo {
                    kind: value.type_info().kind(),
                },
            });
            row.values.push(value);
        }
        Ok(Self(row))
    }
}

pub(super) fn decode_time<T>(value: &str) -> Result<T>
where
    T: std::str::FromStr<Err = jiff::Error>,
{
    value
        .parse()
        .or_else(|_| format!("{value}Z").parse())
        .map_err(Into::into)
}
