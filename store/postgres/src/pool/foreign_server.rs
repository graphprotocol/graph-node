use diesel_async::SimpleAsyncConnection;
use graph::{
    prelude::{
        ENV_VARS, StoreError,
        anyhow::{self, anyhow, bail},
    },
    util::security::SafeDisplay,
};

use std::fmt::Write;

use postgres::config::{Config, Host};

use crate::primary::NAMESPACE_PUBLIC;
use crate::{AsyncPgConnection, catalog};
use crate::{PRIMARY_SHARD, Shard};

use super::{PRIMARY_PUBLIC, PRIMARY_TABLES, SHARDED_TABLES};

#[derive(Clone)]
pub struct ForeignServer {
    pub name: String,
    pub shard: Shard,
    pub user: String,
    pub password: String,
    pub host: String,
    pub port: u16,
    pub dbname: String,
}

impl ForeignServer {
    /// The name of the foreign server under which data for `shard` is
    /// accessible
    pub fn name(shard: &Shard) -> String {
        format!("shard_{}", shard.as_str())
    }

    /// The name of the schema under which the `subgraphs` schema for
    /// `shard` is accessible in shards that are not `shard`. In most cases
    /// you actually want to use `metadata_schema_in`
    pub fn metadata_schema(shard: &Shard) -> String {
        format!("{}_subgraphs", Self::name(shard))
    }

    /// The name of the schema under which the `subgraphs` schema for
    /// `shard` is accessible in the shard `current`. It is permissible for
    /// `shard` and `current` to be the same.
    pub fn metadata_schema_in(shard: &Shard, current: &Shard) -> String {
        if shard == current {
            "subgraphs".to_string()
        } else {
            Self::metadata_schema(shard)
        }
    }

    pub fn new_from_raw(shard: String, postgres_url: &str) -> Result<Self, anyhow::Error> {
        Self::new(Shard::new(shard)?, postgres_url)
    }

    /// Use `host` and `port`, where given, instead of the ones from the
    /// connection string as the address other shards' databases connect to
    /// through `postgres_fdw`. This matters when `graph-node` reaches a
    /// database at an address that the databases themselves can't use, for
    /// example a connection pooler or a private endpoint that only exists
    /// in `graph-node`'s network
    pub fn with_fdw_address(mut self, host: Option<&str>, port: Option<u16>) -> Self {
        if let Some(host) = host {
            self.host = host.to_string();
        }
        if let Some(port) = port {
            self.port = port;
        }
        self
    }

    pub fn new(shard: Shard, postgres_url: &str) -> Result<Self, anyhow::Error> {
        let config: Config = match postgres_url.parse() {
            Ok(config) => config,
            Err(e) => panic!(
                "failed to parse Postgres connection string `{}`: {}",
                SafeDisplay(postgres_url),
                e
            ),
        };

        let host = match config.get_hosts().first() {
            Some(Host::Tcp(host)) => host.to_string(),
            _ => bail!("can not find host name in `{}`", SafeDisplay(postgres_url)),
        };

        let user = config
            .get_user()
            .ok_or_else(|| anyhow!("could not find user in `{}`", SafeDisplay(postgres_url)))?
            .to_string();
        let password = String::from_utf8(
            config
                .get_password()
                .ok_or_else(|| {
                    anyhow!(
                        "could not find password in `{}`; you must provide one.",
                        SafeDisplay(postgres_url)
                    )
                })?
                .into(),
        )?;
        let port = config.get_ports().first().cloned().unwrap_or(5432u16);
        let dbname = config
            .get_dbname()
            .map(|s| s.to_string())
            .ok_or_else(|| anyhow!("could not find user in `{}`", SafeDisplay(postgres_url)))?;

        Ok(Self {
            name: Self::name(&shard),
            shard,
            user,
            password,
            host,
            port,
            dbname,
        })
    }

    /// Create a new foreign server and user mapping on `conn` for this foreign
    /// server
    pub(super) async fn create(&self, conn: &mut AsyncPgConnection) -> Result<(), StoreError> {
        let query = format!(
            "\
        create server \"{name}\"
               foreign data wrapper postgres_fdw
               options (host '{remote_host}', \
                        port '{remote_port}', \
                        dbname '{remote_db}', \
                        fetch_size '{fetch_size}', \
                        updatable 'false');
        create user mapping
               for current_user server \"{name}\"
               options (user '{remote_user}', password '{remote_password}');",
            name = self.name,
            remote_host = self.host,
            remote_port = self.port,
            remote_db = self.dbname,
            remote_user = self.user,
            remote_password = self.password,
            fetch_size = ENV_VARS.store.fdw_fetch_size,
        );
        Ok(conn.batch_execute(&query).await?)
    }

    /// Update an existing user mapping with possibly new details
    pub(super) async fn update(&self, conn: &mut AsyncPgConnection) -> Result<(), StoreError> {
        let options = catalog::server_options(conn, &self.name).await?;
        let set_or_add = |option: &str| -> &'static str {
            if options.contains_key(option) {
                "set"
            } else {
                "add"
            }
        };

        let query = format!(
            "\
        alter server \"{name}\"
              options (set host '{remote_host}', \
                       {set_port} port '{remote_port}', \
                       set dbname '{remote_db}', \
                       {set_fetch_size} fetch_size '{fetch_size}');
        alter user mapping
              for current_user server \"{name}\"
              options (set user '{remote_user}', set password '{remote_password}');",
            name = self.name,
            remote_host = self.host,
            set_port = set_or_add("port"),
            set_fetch_size = set_or_add("fetch_size"),
            remote_port = self.port,
            remote_db = self.dbname,
            remote_user = self.user,
            remote_password = self.password,
            fetch_size = ENV_VARS.store.fdw_fetch_size,
        );
        Ok(conn.batch_execute(&query).await?)
    }

    /// Map key tables from the primary into our local schema. If we are the
    /// primary, set them up as views.
    pub(super) async fn map_primary(
        conn: &mut AsyncPgConnection,
        shard: &Shard,
    ) -> Result<(), StoreError> {
        catalog::recreate_schema(conn, PRIMARY_PUBLIC).await?;

        let mut query = String::new();
        for table_name in PRIMARY_TABLES {
            let create_stmt = if shard == &*PRIMARY_SHARD {
                format!(
                    "create view {nsp}.{table_name} as select * from public.{table_name};",
                    nsp = PRIMARY_PUBLIC,
                    table_name = table_name
                )
            } else {
                catalog::create_foreign_table(
                    conn,
                    NAMESPACE_PUBLIC,
                    table_name,
                    PRIMARY_PUBLIC,
                    Self::name(&PRIMARY_SHARD).as_str(),
                )
                .await?
            };
            write!(query, "{}", create_stmt)?;
        }
        conn.batch_execute(&query).await?;
        Ok(())
    }

    /// Map the `subgraphs` schema from the foreign server `self` into the
    /// database accessible through `conn`
    pub(super) async fn map_metadata(
        &self,
        conn: &mut AsyncPgConnection,
    ) -> Result<(), StoreError> {
        let nsp = Self::metadata_schema(&self.shard);
        catalog::recreate_schema(conn, &nsp).await?;
        let mut query = String::new();
        for (src_nsp, src_tables) in SHARDED_TABLES {
            for src_table in src_tables {
                let create_stmt =
                    catalog::create_foreign_table(conn, src_nsp, src_table, &nsp, &self.name)
                        .await?;
                write!(query, "{}", create_stmt)?;
            }
        }
        Ok(conn.batch_execute(&query).await?)
    }

    pub(super) async fn needs_remap(
        &self,
        conn: &mut AsyncPgConnection,
    ) -> Result<bool, StoreError> {
        fn different(mut existing: Vec<String>, mut needed: Vec<String>) -> bool {
            existing.sort();
            needed.sort();
            existing != needed
        }

        if self.shard == *PRIMARY_SHARD {
            let existing = catalog::foreign_tables(conn, PRIMARY_PUBLIC).await?;
            let needed = PRIMARY_TABLES
                .into_iter()
                .map(String::from)
                .collect::<Vec<_>>();
            if different(existing, needed) {
                return Ok(true);
            }
        }

        let existing = catalog::foreign_tables(conn, &Self::metadata_schema(&self.shard)).await?;
        let needed = SHARDED_TABLES
            .iter()
            .flat_map(|(_, tables)| *tables)
            .map(|table| table.to_string())
            .collect::<Vec<_>>();
        Ok(different(existing, needed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fdw_address_overrides_connection() {
        let url = "postgresql://graph:pw@client-endpoint:6432/graph";

        let server = ForeignServer::new_from_raw("shard_1".to_string(), url).unwrap();
        assert_eq!(
            (server.host.as_str(), server.port),
            ("client-endpoint", 6432)
        );

        let server = ForeignServer::new_from_raw("shard_1".to_string(), url)
            .unwrap()
            .with_fdw_address(Some("10.0.0.5"), Some(5432));
        assert_eq!((server.host.as_str(), server.port), ("10.0.0.5", 5432));
        assert_eq!(server.user, "graph");
        assert_eq!(server.dbname, "graph");

        let server = ForeignServer::new_from_raw("shard_1".to_string(), url)
            .unwrap()
            .with_fdw_address(Some("10.0.0.5"), None);
        assert_eq!((server.host.as_str(), server.port), ("10.0.0.5", 6432));
    }
}
