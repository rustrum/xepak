use std::borrow::Cow;
use std::collections::HashMap;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

use crate::XepakError;
use crate::sql_key_args::ParametrizedQuery;
use crate::xepak_data::XepakValue;
use crate::xepak_data::sql::{SqlxBindable, SqlxValue};
use indexmap::IndexMap;
use serde::Deserialize;
use sqlx::migrate::Migrate;
use sqlx::query::Query;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{Acquire, ColumnIndex, Database, IntoArguments, SqlitePool};
use sqlx::{Row, migrate::Migrator};
use sqlx_core::column::Column;

pub async fn init_storage_connectors(
    conf_dir: &Path,
    storages: &[StorageSettings],
) -> Result<HashMap<String, Storage>, XepakError> {
    let mut links = HashMap::new();

    for store_settings in storages {
        match store_settings {
            StorageSettings::Sqlite {
                id,
                file,
                migrations_dir,
                create_db,
                busy_timeout,
                read_only,
                shared_cache,
                cache_size,
                max_connections,
                synchronous,
                journal_mode,
            } => {
                let pool = if file.is_empty() {
                    let options = SqliteConnectOptions::from_str(
                        "sqlite:///file:inmem?mode=memory&cache=shared",
                    )
                    .expect("Constant connection string must work");

                    tracing::info!("Using SQLite in-memory DB");

                    SqlitePoolOptions::new()
                        .max_connections(1)
                        .min_connections(1)
                        .connect_with(options)
                        .await
                        .expect("Must work for in memory")
                } else {
                    let db_file = normalize_config_path(conf_dir, file);
                    create_parent_dirs(&db_file)?;
                    tracing::info!(
                        "Using SQLite storage \"{id}\" with path \"{}\"",
                        db_file.to_str().unwrap_or_default()
                    );

                    let mut options = SqliteConnectOptions::new()
                        .filename(db_file)
                        .create_if_missing(*create_db)
                        .read_only(*read_only)
                        .shared_cache(*shared_cache);

                    // `0` means "use default"; otherwise the raw pragma value is used
                    // (negative = KiB, positive = number of pages).
                    let cache_size = if *cache_size == 0 { -2048 } else { *cache_size };
                    options = options.pragma("cache_size", cache_size.to_string());

                    // `0` means "use default" of 5 seconds.
                    let busy_timeout = if *busy_timeout == 0 {
                        5000
                    } else {
                        *busy_timeout
                    };
                    options = options
                        .busy_timeout(std::time::Duration::from_millis(u64::from(busy_timeout)));

                    // Empty string means "use the SqliteSynchronous default" (FULL).
                    // Otherwise the value is parsed by sqlx via `FromStr`.
                    let synchronous = if synchronous.is_empty() {
                        sqlx::sqlite::SqliteSynchronous::default()
                    } else {
                        sqlx::sqlite::SqliteSynchronous::from_str(synchronous).map_err(|e| {
                            XepakError::Cfg(format!("Invalid `synchronous` value: {e}"))
                        })?
                    };

                    let options = options.synchronous(synchronous);

                    // `journal_mode` is required for a file DB and must not be empty.
                    // The value is parsed by sqlx via `FromStr`.
                    if journal_mode.is_empty() {
                        return Err(XepakError::Cfg(format!(
                            "Storage \"{id}\": `journal_mode` must be set for a file DB"
                        )));
                    }
                    let journal_mode = sqlx::sqlite::SqliteJournalMode::from_str(journal_mode)
                        .map_err(|e| {
                            XepakError::Cfg(format!("Invalid `journal_mode` value: {e}"))
                        })?;

                    let options = options.journal_mode(journal_mode);

                    SqlitePoolOptions::new()
                        .max_connections(*max_connections)
                        .connect_lazy_with(options)
                };

                if !migrations_dir.is_empty() {
                    tracing::debug!("Applying migrations from: {migrations_dir}");
                    let migrations_path = normalize_config_path(conf_dir, migrations_dir);
                    migrate_storage(&pool, &migrations_path).await?;
                }
                let res = links.insert(
                    id.clone(),
                    Storage {
                        pool: StorageConnection::Sqlite(pool),
                    },
                );

                if res.is_some() {
                    tracing::warn!("Duplicate key \"{id}\" found for storage configuration");
                }
            }
        }
    }
    Ok(links)
}

pub fn normalize_config_path(work_dir: &Path, path: &str) -> PathBuf {
    let file_path = PathBuf::from(path);

    if file_path.is_absolute() {
        file_path
    } else {
        work_dir.join(file_path)
    }
}

pub async fn migrate_storage<'a, A>(pool: A, dir: &Path) -> Result<(), XepakError>
where
    A: Acquire<'a>,
    <A::Connection as Deref>::Target: Migrate,
{
    let migrator = Migrator::new(dir)
        .await
        .map_err(|e| XepakError::Storage(format!("{e:?}")))?;

    migrator
        .run(pool)
        .await
        .map_err(|e| XepakError::Storage(format!("{e:?}")))?;

    Ok(())
}

fn create_parent_dirs(file_path: &Path) -> Result<(), XepakError> {
    let Some(parent) = file_path.parent() else {
        return Ok(());
    };
    if parent.as_os_str().is_empty() {
        return Ok(());
    }

    std::fs::create_dir_all(parent).map_err(|err| XepakError::Cfg(err.to_string()))
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, tag = "type", rename_all = "snake_case")]
pub enum StorageSettings {
    Sqlite {
        #[serde(default)]
        id: String,
        file: String,
        #[serde(default)]
        create_db: bool,
        /// SQLite journal mode, passed to SQLite's `journal_mode` pragma.
        /// Required for a file DB; parsed by sqlx from this string, one of:
        /// "delete", "truncate", "persist", "memory", "wal", "off".
        /// Ignored for an in-memory DB.
        #[serde(default)]
        journal_mode: String,
        #[serde(default = "migrations_dir_default")]
        migrations_dir: String,
        /// Busy timeout in milliseconds for the connection.
        /// When the DB is locked by another connection the driver waits up to
        /// this long before returning `SQLITE_BUSY` instead of failing immediately.
        /// `0` (the default) means the default of 5 seconds (5000 ms) is used.
        #[serde(default)]
        busy_timeout: u16,
        /// Synchronous commit mode, passed to SQLite's `synchronous` pragma.
        /// Parsed by sqlx from this string; one of: "off", "normal", "full", "extra".
        /// Empty string (the default) uses the [`SqliteSynchronous`] default (FULL).
        #[serde(default)]
        synchronous: String,
        /// Open the database in read-only mode.
        /// Writes will fail; useful for serving static/replicated data.
        #[serde(default)]
        read_only: bool,
        /// Enable SQLite shared-cache mode.
        /// A single page cache is shared across the connections of this process
        /// instead of each connection having its own. Only meaningful in-process.
        #[serde(default)]
        shared_cache: bool,
        /// Size of the per-connection page cache, passed to SQLite's `cache_size` pragma.
        /// Negative value = size in KiB, positive value = number of pages.
        /// `0` (the default) means the built-in default of `-2048` (2 MiB) is used.
        /// Applied to every physical connection of the pool (per connection, not per pool).
        #[serde(default)]
        cache_size: i32,
        /// Maximum number of connections in the pool.
        /// Controls how many physical connections (and, unless `shared_cache` is on,
        /// how many page caches) may be opened for this storage.
        #[serde(default = "max_connections_default")]
        max_connections: u32,
    },
}

fn max_connections_default() -> u32 {
    10
}

fn migrations_dir_default() -> String {
    "./migrations".to_string()
}

impl StorageSettings {
    pub fn get_id(&self) -> &str {
        match self {
            StorageSettings::Sqlite { id, .. } => id.as_str(),
        }
    }
}

#[derive(Clone)]
pub enum StorageConnection {
    Sqlite(SqlitePool),
}

#[derive(Clone)]
pub struct Storage {
    pool: StorageConnection,
}

impl Storage {
    /// Execute storage query that returns some rows or empty vec.
    pub async fn query<RA: SqlxRequestArgs>(
        &self,
        request: ResourceRequest<'_, RA>,
    ) -> Result<Vec<XepakValue>, XepakError> {
        match &self.pool {
            StorageConnection::Sqlite(pool) => {
                let mut connection = pool
                    .acquire()
                    .await
                    .map_err(|e| XepakError::Storage(format!("{e:?}")))?;
                self.query_impl::<sqlx::Sqlite, RA>(&mut connection, &request)
                    .await
            }
        }
    }

    async fn query_impl<DB, RA>(
        &self,
        connection: &mut <DB as Database>::Connection,
        request: &ResourceRequest<'_, RA>,
    ) -> Result<Vec<XepakValue>, XepakError>
    where
        DB: sqlx::Database,
        RA: SqlxRequestArgs,
        // XepakValue wrapped types
        for<'a> Option<String>: SqlxBindable<'a, DB>,
        for<'a> bool: SqlxBindable<'a, DB>,
        for<'a> i64: SqlxBindable<'a, DB>,
        for<'a> f64: SqlxBindable<'a, DB>,
        for<'a> String: SqlxBindable<'a, DB>,
        for<'a> Vec<u8>: SqlxBindable<'a, DB>,
        // Neede by fetch_all
        <DB as Database>::Arguments: IntoArguments<DB>,
        for<'c> &'c mut <DB as sqlx::Database>::Connection: sqlx::Executor<'c, Database = DB>,
        // Need by map_row
        usize: sqlx::ColumnIndex<<DB as sqlx::Database>::Row>,
        for<'xv> XepakValue: TryFrom<SqlxValue<'xv, DB>, Error = sqlx::error::BoxDynError>,
    {
        let pquery = ParametrizedQuery::new(request.query);
        let query = pquery.build_query("?");
        let sql_query = self.prepare_query::<DB, RA>(request, &pquery, &query)?;

        let result = sql_query
            .fetch_all(&mut *connection)
            .await
            .map_err(|e| XepakError::Other(Arc::new(e.into())))?;

        let mut out = Vec::new();
        for row in result {
            let out_row = self.map_row(row);
            out.push(out_row?.into());
        }

        Ok(out)
    }

    /// Execute query fetch first row and returns it, if result is empty return Null.
    pub async fn query_one<RA: SqlxRequestArgs>(
        &self,
        request: ResourceRequest<'_, RA>,
    ) -> Result<Option<XepakValue>, XepakError> {
        match &self.pool {
            StorageConnection::Sqlite(pool) => {
                let mut connection = pool
                    .acquire()
                    .await
                    .map_err(|e| XepakError::Storage(format!("{e:?}")))?;
                self.query_one_impl::<sqlx::Sqlite, RA>(&mut connection, &request)
                    .await
            }
        }
    }

    async fn query_one_impl<DB, RA>(
        &self,
        connection: &mut <DB as Database>::Connection,
        request: &ResourceRequest<'_, RA>,
    ) -> Result<Option<XepakValue>, XepakError>
    where
        DB: sqlx::Database,
        RA: SqlxRequestArgs,
        // XepakValue wrapped types
        for<'a> Option<String>: SqlxBindable<'a, DB>,
        for<'a> bool: SqlxBindable<'a, DB>,
        for<'a> i64: SqlxBindable<'a, DB>,
        for<'a> f64: SqlxBindable<'a, DB>,
        for<'a> String: SqlxBindable<'a, DB>,
        for<'a> Vec<u8>: SqlxBindable<'a, DB>,
        // Neede by fetch_all
        <DB as Database>::Arguments: IntoArguments<DB>,
        for<'c> &'c mut <DB as sqlx::Database>::Connection: sqlx::Executor<'c, Database = DB>,
        // Need by map_row
        usize: sqlx::ColumnIndex<<DB as sqlx::Database>::Row>,
        for<'xv> XepakValue: TryFrom<SqlxValue<'xv, DB>, Error = sqlx::error::BoxDynError>,
    {
        let pquery = ParametrizedQuery::new(request.query);
        let query = pquery.build_query("?");
        let sql_query = self.prepare_query::<DB, RA>(request, &pquery, &query)?;

        let result = sql_query
            .fetch_optional(&mut *connection)
            .await
            .map_err(|e| XepakError::Other(Arc::new(e.into())))?;

        result
            .map(|r| self.map_row(r).map(|v| v.into()))
            .transpose()
    }

    /// Execute query that must have one row with only one column.
    /// Returns value of this column.
    pub async fn query_value<RA: SqlxRequestArgs>(
        &self,
        request: ResourceRequest<'_, RA>,
    ) -> Result<XepakValue, XepakError> {
        let Some(row) = self.query_one(request).await? else {
            return Err(XepakError::NotConsistent(
                "Expected to have non empty response from DB".to_string(),
            ));
        };
        let row = row.as_map()?;

        tracing::debug!("ONE: {row:?}");

        if row.len() > 1 {
            return Err(XepakError::NotConsistent(format!(
                "Expected to have only single column in response not {}",
                row.len()
            )));
        }

        if let Some(entry) = row.into_iter().next() {
            Ok(entry.1)
        } else {
            Err(XepakError::Unexpected(
                "It is impossible! Row must have at least one column".to_string(),
            ))
        }
    }

    fn prepare_query<'a, DB, RA>(
        &self,
        request: &'a ResourceRequest<'a, RA>,
        pquery: &'a ParametrizedQuery<'a>,
        query: &'a Cow<'a, str>,
    ) -> Result<Query<'a, DB, <DB as Database>::Arguments>, XepakError>
    where
        DB: Database,
        RA: SqlxRequestArgs,
        // XepakValue wrapped types
        Option<String>: SqlxBindable<'a, DB>,
        bool: SqlxBindable<'a, DB>,
        i64: SqlxBindable<'a, DB>,
        f64: SqlxBindable<'a, DB>,
        String: SqlxBindable<'a, DB>,
        Vec<u8>: SqlxBindable<'a, DB>,
    {
        tracing::debug!("Executing query: {}", pquery.get_query());
        tracing::debug!("Executing build: {}", query);

        let mut sql_query = sqlx::query(sqlx::AssertSqlSafe(query.as_ref()));

        tracing::debug!("Query arguments: {:?}", pquery.get_args());
        for argument_name in pquery.get_args() {
            let arg = *argument_name;
            sql_query = request.args.bind_arg(arg, sql_query)?;
        }

        Ok(sql_query)
    }

    fn map_row<DB>(
        &self,
        row: <DB as Database>::Row,
    ) -> Result<IndexMap<String, XepakValue>, XepakError>
    where
        DB: Database,
        usize: ColumnIndex<<DB as Database>::Row>,
        for<'r> XepakValue: TryFrom<SqlxValue<'r, DB>>,
        for<'r> <XepakValue as TryFrom<SqlxValue<'r, DB>>>::Error: std::fmt::Debug,
    {
        // fn map_row(&self, row: AnyRow) -> HashMap<String, XepakValue> {
        let cols = row.columns();
        let mut out_row = IndexMap::new();
        for (idx, c) in cols.iter().enumerate() {
            let col = row
                .try_get_raw(idx)
                .map_err(|e| XepakError::Storage(format!("{e:?}")))?;
            let cval = XepakValue::try_from(SqlxValue::<DB>::new(col))
                .map_err(|e| XepakError::Convert(format!("{e:?}")))?;

            out_row.insert(c.name().to_string(), cval);
        }

        Ok(out_row)
    }
}

pub struct ResourceRequest<'a, RA: StorageRequestArgs> {
    args: &'a RA,
    query: &'a str,
}

impl<'a, RA: StorageRequestArgs> ResourceRequest<'a, RA> {
    pub fn new(query: &'a str, args: &'a RA) -> Self {
        Self { args, query }
    }
}

/// Not sure about this trait maybe request args structure in the future will be different.
/// Or maybe it should be removed
pub trait StorageRequestArgs {}

/// SQLx related request args bind functionality
pub trait SqlxRequestArgs: StorageRequestArgs {
    fn bind_arg<'a, DB>(
        &'a self,
        arg_name: &str,
        query: Query<'a, DB, <DB as sqlx::Database>::Arguments>,
    ) -> Result<Query<'a, DB, <DB as sqlx::Database>::Arguments>, XepakError>
    where
        DB: sqlx::Database,
        // XepakValue wrapped types
        Option<String>: SqlxBindable<'a, DB>,
        bool: SqlxBindable<'a, DB>,
        i64: SqlxBindable<'a, DB>,
        f64: SqlxBindable<'a, DB>,
        String: SqlxBindable<'a, DB>,
        Vec<u8>: SqlxBindable<'a, DB>;
}
