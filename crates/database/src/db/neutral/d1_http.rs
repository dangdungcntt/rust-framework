use std::time::Duration;

use jiff::tz::TimeZone;
use reqwest::Client;
use reqwest::header::{AUTHORIZATION, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sqlx::SqlStr;
use url::Url;

use crate::{Error, Result};

use super::{D1Executor, D1Future, D1Result, Value as BindValue};

fn query_endpoint(base: &str, account: &str, database: &str) -> std::result::Result<Url, &'static str> {
    let valid_id = |id: &str| !id.is_empty() && id.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-');
    if !valid_id(account) {
        return Err("Invalid D1 account ID");
    }
    if !valid_id(database) {
        return Err("Invalid D1 database ID");
    }
    let invalid_base = "The D1 API base must be an HTTP(S) base URL without credentials, query, or fragment";
    let mut endpoint = Url::parse(base.trim()).map_err(|_| invalid_base)?;
    if !matches!(endpoint.scheme(), "http" | "https")
        || endpoint.host().is_none()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
    {
        return Err(invalid_base);
    }
    endpoint
        .path_segments_mut()
        .map_err(|()| invalid_base)?
        .pop_if_empty()
        .extend(["accounts", account, "d1", "database", database, "query"]);
    Ok(endpoint)
}

pub(in crate::db) struct D1HttpClient {
    http: Client,
    endpoint: Url,
    authorization: HeaderValue,
}

#[derive(Serialize)]
struct Query<'a> {
    sql: &'a str,
    params: &'a [Value],
}

#[derive(Deserialize)]
struct Reply {
    success: bool,
    #[serde(default)]
    errors: Vec<ReplyError>,
    result: Option<Vec<ResultSet>>,
}

#[derive(Deserialize)]
struct ReplyError {
    code: Option<u64>,
}

#[derive(Deserialize)]
struct ResultSet {
    success: bool,
    results: Option<Vec<Map<String, Value>>>,
    meta: Option<QueryMetadata>,
}

#[derive(Deserialize)]
struct QueryMetadata {
    changes: Option<u64>,
    last_row_id: Option<i64>,
}

impl D1HttpClient {
    pub(in crate::db) fn new(api_base: &str, account_id: &str, database_id: &str, token: &str) -> Result<Self> {
        let endpoint = query_endpoint(api_base, account_id, database_id).map_err(Error::msg)?;
        let token = token.trim();
        if token.is_empty() || token.bytes().any(|byte| byte.is_ascii_whitespace()) {
            return Err(Error::msg("Invalid D1 bearer token"));
        }
        let mut authorization =
            HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| Error::msg("Invalid D1 bearer token"))?;
        authorization.set_sensitive(true);
        crate::tls::install_crypto_provider();
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(30))
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .map_err(|_| Error::msg("Could not initialize the D1 HTTP client"))?;
        Ok(Self {
            http,
            endpoint,
            authorization,
        })
    }

    async fn query(&self, sql: &str, params: &[BindValue<'_>]) -> Result<D1Result> {
        let params = params.iter().map(encode_parameter).collect::<Result<Vec<_>>>()?;
        let response = self
            .http
            .post(self.endpoint.clone())
            .header(AUTHORIZATION, self.authorization.clone())
            .json(&Query { sql, params: &params })
            .send()
            .await
            .map_err(|error| {
                let reason = if error.is_timeout() {
                    "request timed out"
                } else {
                    "request failed"
                };
                Error::msg(format!("D1 query: {reason}"))
            })?;
        let status = response.status();
        let reply = response.json::<Reply>().await;
        let code = reply.as_ref().ok().and_then(|body| body.errors.first()?.code);
        let failure = |reason: &str| {
            // SQL, parameters and response bodies may contain credentials or user data.
            let code = code.map_or_else(String::new, |code| format!(", code {code}"));
            Error::msg(format!("D1 query: {reason} (HTTP {}{code})", status.as_u16()))
        };
        if !status.is_success() {
            return Err(failure("request rejected"));
        }
        let reply = reply.map_err(|_| failure("invalid response"))?;
        if !reply.success || !reply.errors.is_empty() {
            return Err(failure("query failed"));
        }
        let [result]: [ResultSet; 1] = reply
            .result
            .unwrap_or_default()
            .try_into()
            .map_err(|_| failure("expected one result set"))?;
        if !result.success {
            return Err(failure("query failed"));
        }
        let rows = result.results.ok_or_else(|| failure("missing result rows"))?;
        Ok(D1Result {
            rows_affected: result.meta.as_ref().and_then(|meta| meta.changes),
            last_insert_id: result.meta.and_then(|meta| meta.last_row_id),
            rows,
        })
    }
}

impl D1Executor for D1HttpClient {
    fn execute(&self, sql: SqlStr, parameters: Vec<BindValue<'static>>) -> D1Future<'_> {
        Box::pin(async move { self.query(sql.as_str(), &parameters).await })
    }
}

fn encode_parameter(value: &BindValue<'_>) -> Result<Value> {
    Ok(match value {
        BindValue::Boolean(value) => json!(value.map(i64::from)),
        BindValue::SmallInteger(value) => json!(value),
        BindValue::Integer(value) => json!(value),
        BindValue::BigInteger(value) => json!(value),
        BindValue::UnsignedInteger(value) => json!(value.map(i64::try_from).transpose()?),
        BindValue::Real(value) => json!(value),
        BindValue::Double(value) => json!(value),
        BindValue::Text(value) => json!(value),
        BindValue::Binary(value) => json!(value),
        BindValue::Date(value) => json!(value.map(|value| value.to_string())),
        BindValue::Time(value) => json!(value.map(|value| value.to_string())),
        BindValue::DateTime(value) => {
            json!(value.map(|value| format!("{} {}", value.date(), value.time())))
        }
        BindValue::Timestamp(value) => json!(value.map(|value| {
            let utc = TimeZone::UTC.to_datetime(value);
            format!("{} {}", utc.date(), utc.time())
        })),
        BindValue::Decimal(value) => json!(value.as_ref().map(ToString::to_string)),
        BindValue::Json(value) => json!(value.as_ref().map(serde_json::to_string).transpose()?),
        BindValue::Uuid(value) => json!(value.map(|value| value.to_string())),
        BindValue::Ulid(value) => json!(value.map(|value| value.to_string())),
        _ => return Err(Error::msg("Unsupported D1 query parameter type")),
    })
}
