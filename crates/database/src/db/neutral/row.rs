use std::borrow::Cow;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::Arc;

use jiff::Timestamp;
use jiff::civil::{Date, DateTime, Time};
use sqlx::TypeInfo as _;
use sqlx::{Column as _, Row as _, ValueRef as _};
use ulid::Ulid;
use uuid::Uuid;

use crate::Result;
use crate::numeric::Decimal;
#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
use crate::numeric::DecimalInternals as _;

use super::super::Json;
use super::d1::D1Row;
use super::temporal;
use super::value::Value;

/// A type that a driver-neutral row maps into, for `select_as`, `cursor_as`, and the query builder's
/// `get`.
///
/// Deriving this trait maps each named field from the column with the same name, and
/// `#[db(rename = "column")]` reads a field from a column with another name. Mapping ignores extra
/// columns. A missing column fails, even for an `Option` field.
///
/// `#[db(json)]` deserializes a JSON column into a field that implements
/// `serde::de::DeserializeOwned`. On an `Option<T>` field, both SQL NULL and JSON null read as
/// `None`.
///
/// ```
/// use laravel::db;
///
/// #[derive(db::FromRow)]
/// struct User {
///     id: i64,
///     #[db(rename = "email_address")]
///     email: String,
///     #[db(json)]
///     roles: Vec<String>,
///     #[db(json)]
///     preferences: Option<serde_json::Value>,
/// }
/// ```
///
/// Every [`Decode`] type maps from a row with exactly one column, so `select_as::<i64>()`
/// reads one value from each row. Use `Option<T>` when the column can be SQL NULL.
///
/// A tuple of 1 to 16 [`Decode`] types maps from a row with one column per element, by position.
/// A row with a different number of columns fails.
///
/// ```no_run
/// # async fn example() -> laravel::Result<()> {
/// use std::collections::HashMap;
///
/// use laravel::db;
///
/// let titles: HashMap<String, String> = db::table("roles")
///     .select(["name", "title"])
///     .get::<(String, String)>()
///     .await?
///     .into_iter()
///     .collect();
/// # Ok(()) }
/// ```
pub trait FromRow: Sized {
    /// Build the value from `row`.
    ///
    /// # Errors
    ///
    /// Returns an error when a column is missing, or a column's value can't be decoded.
    fn from_row(row: &AnyRow) -> Result<Self>;

    /// Record that the value was read from the connection named `connection`, as a model does so
    /// that its writes go there too.
    #[doc(hidden)]
    fn __read_from(&mut self, _connection: &Arc<str>) {}
}

/// `T` from `row`, read from the connection named `connection`.
pub(crate) fn read<T: FromRow>(row: &AnyRow, connection: Option<&Arc<str>>) -> Result<T> {
    let mut value = T::from_row(row)?;
    if let Some(connection) = connection {
        value.__read_from(connection);
    }
    Ok(value)
}

impl<T: Decode> FromRow for T {
    fn from_row(row: &AnyRow) -> Result<Self> {
        if row.len() != 1 {
            return Err(crate::error::fail(
                "a single-value database query must return exactly one column",
            ));
        }
        let name = row.column_names()[0].to_owned();
        row.try_get(name)
    }
}

macro_rules! tuple_from_row {
    ($(($($item:ident $index:literal),+)),+) => { $(
        impl<$($item: Decode),+> FromRow for ($($item,)+) {
            fn from_row(row: &AnyRow) -> Result<Self> {
                let expected = [$($index),+].len();
                if row.len() != expected {
                    return Err(crate::error::fail(format!(
                            "a database query mapped to a tuple must return one column per element, {expected} expected and {} returned",
                            row.len()
                        ),
                    ));
                }
                Ok(($(row.try_get::<$item>(ColumnIndex::Position($index))?,)+))
            }
        }
    )+ };
}

tuple_from_row!(
    (A 0),
    (A 0, B 1),
    (A 0, B 1, C 2),
    (A 0, B 1, C 2, D 3),
    (A 0, B 1, C 2, D 3, E 4),
    (A 0, B 1, C 2, D 3, E 4, F 5),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13, O 14),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13, O 14, P 15)
);

/// A row from a driver-neutral query. Each column decodes when you read it with
/// [`try_get`](Self::try_get).
///
/// For a column type [`Decode`] doesn't support, match the backend's variant and read the native
/// `SQLx` row.
#[derive(Debug)]
#[non_exhaustive]
pub enum AnyRow {
    /// A Cloudflare D1 row.
    D1(D1Row),
    /// A native PostgreSQL row.
    #[cfg(feature = "database-postgres")]
    Postgres(sqlx::postgres::PgRow),
    /// A native MySQL row.
    #[cfg(feature = "database-mysql")]
    MySql(sqlx::mysql::MySqlRow),
    /// A native SQLite row.
    #[cfg(feature = "database-sqlite")]
    Sqlite(sqlx::sqlite::SqliteRow),
}

native_from!(
    AnyRow,
    sqlx::postgres::PgRow,
    sqlx::mysql::MySqlRow,
    sqlx::sqlite::SqliteRow
);

/// A column's zero-based position or name.
#[derive(Debug)]
pub enum ColumnIndex<'a> {
    /// A zero-based position.
    Position(usize),
    /// A column name, matched as the backend's `SQLx` driver matches it.
    Name(Cow<'a, str>),
}

impl From<usize> for ColumnIndex<'_> {
    fn from(value: usize) -> Self {
        Self::Position(value)
    }
}

impl<'a> From<&'a str> for ColumnIndex<'a> {
    fn from(value: &'a str) -> Self {
        Self::Name(value.into())
    }
}

impl From<String> for ColumnIndex<'_> {
    fn from(value: String) -> Self {
        Self::Name(value.into())
    }
}

impl AnyRow {
    /// Read a column by name or zero-based position, decoded as `T`. Integers convert between widths
    /// only when the value fits.
    ///
    /// # Errors
    ///
    /// Returns an error when the column is missing, it's NULL and `T` isn't an `Option`, its type
    /// doesn't decode as `T`, or an integer doesn't fit. The error names the column as you passed it.
    pub fn try_get<'a, T: Decode>(&self, index: impl Into<ColumnIndex<'a>>) -> Result<T> {
        let column = index.into();
        let index = match &column {
            ColumnIndex::Position(index) => dispatch!(self, AnyRow, row => row.try_column(*index)?.ordinal()),
            ColumnIndex::Name(name) => dispatch!(self, AnyRow, row => row.try_column(name.as_ref())?.ordinal()),
        };

        // Reject SQL NULL before native decoders can substitute an empty value...
        let result = if !T::NULLABLE && dispatch!(self, AnyRow, row => row.try_get_raw(index)?.is_null()) {
            Err(sqlx::error::UnexpectedNullError.into())
        } else {
            T::decode(self, index)
        };

        result.map_err(|cause| {
            sqlx::Error::ColumnDecode {
                index: match column {
                    ColumnIndex::Position(index) => index.to_string(),
                    ColumnIndex::Name(name) => name.into_owned(),
                },
                source: cause.into(),
            }
            .into()
        })
    }

    /// Return the number of columns.
    pub fn len(&self) -> usize {
        dispatch!(self, AnyRow, row => row.len())
    }

    /// Return whether the row has no columns.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Return the column names in the order the query returned them.
    pub fn column_names(&self) -> Vec<&str> {
        dispatch!(self, AnyRow, row => row.columns().iter().map(sqlx::Column::name).collect())
    }

    /// The value of the column `name` as the column's database type decodes it, so binding it
    /// compares it with the column as the same type.
    pub(crate) fn value(&self, column: ColumnIndex<'_>) -> Result<Value<'static>> {
        let index = match column {
            ColumnIndex::Position(index) => index,
            ColumnIndex::Name(name) => dispatch!(self, AnyRow, row => row.try_column(name.as_ref())?.ordinal()),
        };
        if dispatch!(self, AnyRow, row => row.try_get_raw(index)?.is_null()) {
            return Ok(Value::Text(None));
        }
        let kind = dispatch!(self, AnyRow, row => row.try_get_raw(index)?.type_info().name().to_owned());

        Ok(match self {
            Self::D1(_) => match kind.as_str() {
                "BOOLEAN" => self.try_get::<bool>(index)?.into(),
                "BIGINT" => self.try_get::<i64>(index)?.into(),
                "DOUBLE" => self.try_get::<f64>(index)?.into(),
                "BLOB" => self.try_get::<Vec<u8>>(index)?.into(),
                _ => self.try_get::<String>(index)?.into(),
            },
            #[cfg(feature = "database-postgres")]
            Self::Postgres(_) => match kind.as_str() {
                "BOOL" => self.try_get::<bool>(index)?.into(),
                "INT2" | "INT4" | "INT8" => self.try_get::<i64>(index)?.into(),
                "FLOAT4" | "FLOAT8" => self.try_get::<f64>(index)?.into(),
                "NUMERIC" => self.try_get::<Decimal>(index)?.into(),
                "TIMESTAMPTZ" => self.try_get::<Timestamp>(index)?.into(),
                "TIMESTAMP" => self.try_get::<DateTime>(index)?.into(),
                "DATE" => self.try_get::<Date>(index)?.into(),
                "TIME" => self.try_get::<Time>(index)?.into(),
                "UUID" => self.try_get::<Uuid>(index)?.into(),
                _ => self.try_get::<String>(index)?.into(),
            },
            #[cfg(feature = "database-mysql")]
            Self::MySql(_) => match kind.as_str() {
                kind if kind.contains("UNSIGNED") => self.try_get::<u64>(index)?.into(),
                "BOOLEAN" => self.try_get::<bool>(index)?.into(),
                kind if kind.ends_with("INT") || kind == "YEAR" => self.try_get::<i64>(index)?.into(),
                "FLOAT" | "DOUBLE" => self.try_get::<f64>(index)?.into(),
                "DECIMAL" => self.try_get::<Decimal>(index)?.into(),
                "TIMESTAMP" => self.try_get::<Timestamp>(index)?.into(),
                "DATETIME" => self.try_get::<DateTime>(index)?.into(),
                "DATE" => self.try_get::<Date>(index)?.into(),
                "TIME" => self.try_get::<Time>(index)?.into(),
                _ => self.try_get::<String>(index)?.into(),
            },
            #[cfg(feature = "database-sqlite")]
            Self::Sqlite(_) => match kind.as_str() {
                "INTEGER" => self.try_get::<i64>(index)?.into(),
                "REAL" => self.try_get::<f64>(index)?.into(),
                _ => self.try_get::<String>(index)?.into(),
            },
        })
    }
}

/// A type that [`AnyRow::try_get`] can read a column as.
///
/// Primitives, strings, bytes, dates and times, decimals, JSON, UUIDs, ULIDs, IP addresses, and
/// `Option` of each implement it.
///
/// Implement it for your own column types, usually by decoding a supported type and converting it.
/// For a struct with one field, derive `Newtype` instead.
/// `AnyRow::try_get` rejects SQL NULL before calling `decode`, and `Option<T>` decodes NULL as `None`
/// for every `T: Decode`. A type that implements `Decode` also maps a one-column row with
/// [`FromRow`], so it works as a `FromRow` field and with `pluck` and `value`.
///
/// ```
/// use std::net::SocketAddr;
///
/// use laravel::db::{AnyRow, Decode};
///
/// struct Email(String);
///
/// impl Decode for Email {
///     fn decode(row: &AnyRow, index: usize) -> laravel::Result<Self> {
///         String::decode(row, index).map(Email)
///     }
/// }
///
/// struct Endpoint(SocketAddr);
///
/// impl Decode for Endpoint {
///     fn decode(row: &AnyRow, index: usize) -> laravel::Result<Self> {
///         Ok(Endpoint(String::decode(row, index)?.parse()?))
///     }
/// }
/// ```
#[diagnostic::on_unimplemented(note = "mark a `FromRow` field `#[db(json)]` to decode it from a JSON column")]
pub trait Decode: Sized {
    /// Whether SQL NULL decodes into this type, as it does into `Option<T>`.
    /// When `false`, `AnyRow::try_get` fails on NULL without calling [`Decode::decode`].
    const NULLABLE: bool = false;

    /// Decode the column at the zero-based position `index`.
    ///
    /// # Errors
    ///
    /// Returns an error when the column's value can't be converted into this type.
    fn decode(row: &AnyRow, index: usize) -> Result<Self>;
}

#[doc(hidden)]
pub fn __decode_enum<T: serde::de::DeserializeOwned>(row: &AnyRow, index: usize) -> Result<T> {
    let value = String::decode(row, index)?;
    Ok(serde_json::from_value(serde_json::Value::String(value))?)
}

/// The cause of a native decoding error, without the column `try_get` adds itself.
pub(super) fn native(error: sqlx::Error) -> crate::Error {
    match error {
        sqlx::Error::ColumnDecode { source, .. } => anyhow::Error::from_boxed(source).into(),
        error => error.into(),
    }
}

impl Decode for i64 {
    fn decode(row: &AnyRow, index: usize) -> Result<Self> {
        let value = match row {
            AnyRow::D1(row) => row.try_get(index),
            #[cfg(feature = "database-postgres")]
            AnyRow::Postgres(native_row) => match native_row.try_get_raw(index)?.type_info().name() {
                "INT2" => native_row.try_get::<i16, _>(index).map(Self::from),
                "INT4" => native_row.try_get::<i32, _>(index).map(Self::from),
                "NUMERIC" => return whole(&Decimal::decode(row, index)?),
                _ => native_row.try_get(index),
            },
            #[cfg(feature = "database-mysql")]
            AnyRow::MySql(native_row) => {
                let type_name = native_row.try_get_raw(index)?.type_info().name().to_owned();
                if type_name.contains("UNSIGNED") {
                    let value = native_row.try_get::<u64, _>(index).map_err(native)?;
                    return Ok(Self::try_from(value)?);
                }
                if type_name == "DECIMAL" {
                    return whole(&Decimal::decode(row, index)?);
                }
                // SQLx has no Rust type for YEAR, which MySQL 8.4 reports for `year(..)`. It
                // arrives as a two-byte integer.
                if type_name == "YEAR" {
                    return native_row
                        .try_get_unchecked::<u16, _>(index)
                        .map(Self::from)
                        .map_err(native);
                }
                native_row.try_get(index)
            }
            #[cfg(feature = "database-sqlite")]
            AnyRow::Sqlite(row) => row.try_get(index),
        };

        value.map_err(native)
    }
}

/// A whole number that arrived as a decimal, such as a `sum` of integers on PostgreSQL or MySQL.
#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
fn whole(value: &Decimal) -> Result<i64> {
    if !value.is_integer() {
        return Err(crate::Error::msg(format!("the decimal {value} isn't a whole number")));
    }
    value
        .to_i64()
        .ok_or_else(|| crate::Error::msg(format!("the decimal {value} doesn't fit in an i64")))
}

macro_rules! integer {
    ($($type:ty),+) => { $(
        impl Decode for $type {
            fn decode(row: &AnyRow, index: usize) -> Result<Self> {
                Ok(Self::try_from(i64::decode(row, index)?)?)
            }
        }
    )+ };
}

integer!(i8, i16, i32);

impl Decode for u64 {
    fn decode(row: &AnyRow, index: usize) -> Result<Self> {
        match row {
            #[cfg(feature = "database-mysql")]
            AnyRow::MySql(native_row) if native_row.try_get_raw(index)?.type_info().name().contains("UNSIGNED") => {
                native_row.try_get(index).map_err(native)
            }
            _ => Ok(Self::try_from(i64::decode(row, index)?)?),
        }
    }
}

macro_rules! unsigned {
    ($($type:ty),+) => { $(
        impl Decode for $type {
            fn decode(row: &AnyRow, index: usize) -> Result<Self> {
                Ok(Self::try_from(u64::decode(row, index)?)?)
            }
        }
    )+ };
}

unsigned!(u8, u16, u32, usize);

impl Decode for f64 {
    fn decode(row: &AnyRow, index: usize) -> Result<Self> {
        let value = match row {
            #[cfg(feature = "database-postgres")]
            AnyRow::Postgres(row) if row.try_get_raw(index)?.type_info().name() == "FLOAT4" => {
                row.try_get::<f32, _>(index).map(Self::from)
            }
            _ => dispatch!(row, AnyRow, row => row.try_get(index)),
        };

        value.map_err(native)
    }
}

macro_rules! native {
    ($($type:ty),+) => { $(
        impl Decode for $type {
            fn decode(row: &AnyRow, index: usize) -> Result<Self> {
                dispatch!(row, AnyRow, row => row.try_get(index)).map_err(native)
            }
        }
    )+ };
}

native!(Vec<u8>);

impl Decode for bool {
    fn decode(row: &AnyRow, index: usize) -> Result<Self> {
        if let AnyRow::D1(row) = row
            && row.try_get_raw(index)?.type_info().name() == "BIGINT"
        {
            return Ok(row.try_get::<i64, _>(index)? != 0);
        }
        dispatch!(row, AnyRow, row => row.try_get(index)).map_err(native)
    }
}

impl Decode for f32 {
    fn decode(row: &AnyRow, index: usize) -> Result<Self> {
        if let AnyRow::D1(row) = row {
            return Ok(row.try_get::<f64, _>(index)? as f32);
        }
        dispatch!(row, AnyRow, row => row.try_get(index)).map_err(native)
    }
}

/// A PostgreSQL `uuid` reads as text too, as MySQL and SQLite store it.
impl Decode for String {
    fn decode(row: &AnyRow, index: usize) -> Result<Self> {
        match row {
            AnyRow::D1(row) => row.try_get(index).map_err(native),
            #[cfg(feature = "database-postgres")]
            AnyRow::Postgres(native_row) => match native_row.try_get_raw(index)?.type_info().name() {
                "UUID" => Ok(Uuid::decode(row, index)?.to_string()),
                _ => native_row.try_get(index).map_err(native),
            },
            #[cfg(feature = "database-mysql")]
            AnyRow::MySql(row) => row.try_get(index).map_err(native),
            #[cfg(feature = "database-sqlite")]
            AnyRow::Sqlite(row) => row.try_get(index).map_err(native),
        }
    }
}

macro_rules! address {
    ($($type:ty),+) => { $(
        impl Decode for $type {
            fn decode(row: &AnyRow, index: usize) -> Result<Self> {
                Ok(String::decode(row, index)?.parse()?)
            }
        }
    )+ };
}

address!(IpAddr, Ipv4Addr, Ipv6Addr);

impl<T: serde::de::DeserializeOwned> Decode for Json<T> {
    fn decode(row: &AnyRow, index: usize) -> Result<Self> {
        match row {
            AnyRow::D1(row) => Ok(Self(serde_json::from_str(row.try_get(index)?)?)),
            #[cfg(feature = "database-postgres")]
            AnyRow::Postgres(row) => row.try_get(index).map_err(native),
            #[cfg(feature = "database-mysql")]
            AnyRow::MySql(row) => row.try_get(index).map_err(native),
            #[cfg(feature = "database-sqlite")]
            AnyRow::Sqlite(row) => row.try_get(index).map_err(native),
        }
    }
}

impl Decode for serde_json::Value {
    fn decode(row: &AnyRow, index: usize) -> Result<Self> {
        Json::<Self>::decode(row, index).map(|value| value.0)
    }
}

impl Decode for Uuid {
    fn decode(row: &AnyRow, index: usize) -> Result<Self> {
        match row {
            #[cfg(feature = "database-postgres")]
            AnyRow::Postgres(native_row) if native_row.try_get_raw(index)?.type_info().name() == "UUID" => {
                native_row.try_get(index).map_err(native)
            }
            _ => Ok(String::decode(row, index)?.parse()?),
        }
    }
}

/// pgvector sends a vector as its dimension count, an unused word, and big-endian floats, and
/// MariaDB as packed little-endian floats.
impl Decode for crate::db::Vector {
    #[cfg_attr(
        not(any(feature = "database-mysql", feature = "database-postgres")),
        expect(
            unused_variables,
            unreachable_code,
            reason = "only SQLite is enabled, which has no vector columns"
        )
    )]
    fn decode(row: &AnyRow, index: usize) -> Result<Self> {
        let components: Vec<f32> = match row {
            AnyRow::D1(_) => return Err(crate::error::fail("D1 has no vector columns")),
            #[cfg(feature = "database-postgres")]
            AnyRow::Postgres(native_row) => {
                let value = native_row.try_get_raw(index)?;
                match value.format() {
                    sqlx::postgres::PgValueFormat::Binary => {
                        let bytes = value.as_bytes().map_err(anyhow::Error::from_boxed)?;
                        bytes
                            .get(4..)
                            .ok_or_else(|| crate::error::fail("a pgvector value is shorter than its header"))?
                            .as_chunks::<4>()
                            .0
                            .iter()
                            .map(|chunk| f32::from_be_bytes(*chunk))
                            .collect()
                    }
                    sqlx::postgres::PgValueFormat::Text => {
                        serde_json::from_str(value.as_str().map_err(anyhow::Error::from_boxed)?)?
                    }
                }
            }
            #[cfg(feature = "database-mysql")]
            AnyRow::MySql(native_row) => native_row
                .try_get_unchecked::<Vec<u8>, _>(index)
                .map_err(native)?
                .as_chunks::<4>()
                .0
                .iter()
                .map(|chunk| f32::from_le_bytes(*chunk))
                .collect(),
            #[cfg(feature = "database-sqlite")]
            AnyRow::Sqlite(_) => return Err(crate::error::fail("SQLite has no vector columns")),
        };

        Ok(components.into())
    }
}

impl Decode for Ulid {
    fn decode(row: &AnyRow, index: usize) -> Result<Self> {
        Ok(String::decode(row, index)?.parse()?)
    }
}

macro_rules! temporal {
    ($type:ty, $native:ty, $convert:ident, $sqlite:expr) => {
        temporal!(
            $type,
            $native,
            $convert,
            |row: &sqlx::mysql::MySqlRow, index| row.try_get::<$native, _>(index),
            $sqlite
        );
    };
    ($type:ty, $native:ty, $convert:ident, $mysql:expr, $sqlite:expr) => {
        temporal!(
            $type,
            $native,
            $convert,
            |row: &sqlx::postgres::PgRow, index| row.try_get::<$native, _>(index),
            $mysql,
            $sqlite
        );
    };
    ($type:ty, $native:ty, $convert:ident, $postgres:expr, $mysql:expr, $sqlite:expr) => {
        impl Decode for $type {
            fn decode(row: &AnyRow, index: usize) -> Result<Self> {
                #[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
                let convert = |value: sqlx::Result<$native>| {
                    temporal::$convert(value.map_err(native)?)
                        .map_err(|error| anyhow::Error::from_boxed(error.into()).into())
                };

                match row {
                    AnyRow::D1(row) => super::d1::decode_time(row.try_get(index)?),
                    #[cfg(feature = "database-postgres")]
                    AnyRow::Postgres(row) => {
                        temporal::guard_postgres(row, index).map_err(native)?;
                        convert(($postgres)(row, index))
                    }
                    #[cfg(feature = "database-mysql")]
                    AnyRow::MySql(row) => convert(($mysql)(row, index)),
                    #[cfg(feature = "database-sqlite")]
                    AnyRow::Sqlite(row) => $sqlite(row, index),
                }
            }
        }
    };
}

temporal!(Date, time::Date, from_date, temporal::sqlite::decode_date);
temporal!(
    Time,
    time::Time,
    from_time,
    temporal::mysql_time,
    temporal::sqlite::decode_time
);
// A date and time column with a time zone and one without both decode into `DateTime` and
// `Timestamp`. SQLx runs every connection in UTC, so a value without a time zone is a UTC time.
temporal!(
    DateTime,
    time::PrimitiveDateTime,
    from_datetime,
    |row: &sqlx::postgres::PgRow, index| match row.try_get_raw(index)?.type_info().name() {
        "TIMESTAMPTZ" => row
            .try_get::<time::OffsetDateTime, _>(index)
            .map(|value| time::PrimitiveDateTime::new(value.date(), value.time())),
        _ => row.try_get::<time::PrimitiveDateTime, _>(index),
    },
    |row: &sqlx::mysql::MySqlRow, index| match row.try_get_raw(index)?.type_info().name() {
        "TIMESTAMP" => row
            .try_get::<time::OffsetDateTime, _>(index)
            .map(|value| time::PrimitiveDateTime::new(value.date(), value.time())),
        _ => row.try_get::<time::PrimitiveDateTime, _>(index),
    },
    temporal::sqlite::decode_datetime
);
temporal!(
    Timestamp,
    time::OffsetDateTime,
    from_timestamp,
    |row: &sqlx::postgres::PgRow, index| match row.try_get_raw(index)?.type_info().name() {
        "TIMESTAMP" => row
            .try_get::<time::PrimitiveDateTime, _>(index)
            .map(time::PrimitiveDateTime::assume_utc),
        _ => row.try_get::<time::OffsetDateTime, _>(index),
    },
    |row: &sqlx::mysql::MySqlRow, index| row.try_get::<time::OffsetDateTime, _>(index),
    temporal::sqlite::decode_timestamp
);

impl Decode for Decimal {
    fn decode(row: &AnyRow, index: usize) -> Result<Self> {
        match row {
            AnyRow::D1(native_row) => match native_row.try_get_raw(index)?.type_info().name() {
                "BIGINT" => Ok(i64::decode(row, index)?.into()),
                "DOUBLE" => Ok(f64::decode(row, index)?.to_string().parse()?),
                _ => Ok(String::decode(row, index)?.parse()?),
            },
            #[cfg(feature = "database-postgres")]
            AnyRow::Postgres(native_row) => {
                let raw = native_row.try_get_raw(index).map_err(native)?;
                match raw.type_info().name() {
                    "INT2" | "INT4" | "INT8" => Ok(i64::decode(row, index)?.into()),
                    _ => {
                        let value = native_row.try_get::<bigdecimal::BigDecimal, _>(index).map_err(native)?;
                        Ok(Decimal::from_bigdecimal(postgres_decimal_with_scale(&raw, value)))
                    }
                }
            }
            #[cfg(feature = "database-mysql")]
            AnyRow::MySql(native_row) => {
                let type_name = native_row.try_get_raw(index)?.type_info().name().to_owned();
                match type_name.split(' ').next() {
                    Some("TINYINT" | "SMALLINT" | "MEDIUMINT" | "INT" | "BIGINT") if type_name.contains("UNSIGNED") => {
                        Ok(u64::decode(row, index)?.into())
                    }
                    Some("TINYINT" | "SMALLINT" | "MEDIUMINT" | "INT" | "BIGINT") => {
                        Ok(i64::decode(row, index)?.into())
                    }
                    _ => native_row
                        .try_get::<bigdecimal::BigDecimal, _>(index)
                        .map(Decimal::from_bigdecimal)
                        .map_err(native),
                }
            }
            #[cfg(feature = "database-sqlite")]
            // A `decimal` column has numeric affinity, so SQLite stores a fraction as a float. Its
            // shortest representation gives back the written decimal up to 15 significant digits.
            AnyRow::Sqlite(native_row) => match native_row.try_get_raw(index)?.type_info().name() {
                "INTEGER" => Ok(i64::decode(row, index)?.into()),
                "REAL" => Ok(f64::decode(row, index)?.to_string().parse()?),
                _ => Ok(native_row.try_get::<String, _>(index).map_err(native)?.parse()?),
            },
        }
    }
}

#[cfg(feature = "database-postgres")]
fn postgres_decimal_with_scale(
    raw: &sqlx::postgres::PgValueRef<'_>,
    value: bigdecimal::BigDecimal,
) -> bigdecimal::BigDecimal {
    if raw.type_info().name() != "NUMERIC" || raw.format() != sqlx::postgres::PgValueFormat::Binary {
        return value;
    }
    let Ok(bytes) = raw.as_bytes() else {
        return value;
    };
    if bytes.len() < 8 {
        return value;
    }
    // PostgreSQL's binary NUMERIC header is [ndigits: u16, weight: i16, sign: u16, dscale: i16].
    // sqlx decodes base-10000 digit groups without applying dscale, padding fractional values to
    // multiples of 4 digits and stripping trailing fractional zeros from whole values.
    let dscale = i16::from_be_bytes([bytes[6], bytes[7]]);
    if dscale < 0 {
        return value;
    }
    let scale = i64::from(dscale);
    if scale == 0 && value.fractional_digit_count() <= 0 {
        return value;
    }
    value.with_scale(scale)
}

impl<T: Decode> Decode for Option<T> {
    const NULLABLE: bool = true;

    fn decode(row: &AnyRow, index: usize) -> Result<Self> {
        if dispatch!(row, AnyRow, row => row.try_get_raw(index)?.is_null()) {
            return Ok(None);
        }
        T::decode(row, index).map(Some)
    }
}
