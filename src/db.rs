//! SeaORM Postgres layer: connection seam, entity, migration, and the
//! metadata-index operations. Used by the `direct-gcs` and `wal` backends.
//!
//! ## Connection seam
//!
//! In the wider ecosystem, a `DatabaseConnection` is produced by the shared
//! `rust-database` lib's factory (which also owns migrations). That crate is
//! not wired in here yet, so [`connect`] builds a SeaORM connection directly
//! and applies this component's migration. **This single function is the
//! intended swap point** — replace its body with a call into `rust-database`
//! and register [`migration::Migrator`] with that lib's migrator.

use std::collections::{BTreeMap, HashMap};

use sea_orm::sea_query::extension::postgres::PgBinOper;
use sea_orm::sea_query::{Alias, Expr};
pub use sea_orm::DatabaseConnection;
use sea_orm::{
    ActiveValue::Set, ColumnTrait, DbErr, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
};
use sea_orm_migration::MigratorTrait;

use crate::types::{
    CaptureError, CaptureQuery, CaptureRef, CaptureResult, ExecutionCapture, Version,
};

/// Replaceable seam (see module docs). Builds a connection from a URL and
/// applies the capture migration. Swap the body for the `rust-database`
/// factory when integrating with the shared ecosystem.
pub async fn connect(database_url: &str) -> CaptureResult<DatabaseConnection> {
    let db = sea_orm::Database::connect(database_url)
        .await
        .map_err(|e| CaptureError::Storage(format!("Pg connect: {e}")))?;
    migration::Migrator::up(&db, None)
        .await
        .map_err(|e| CaptureError::Storage(format!("migration: {e}")))?;
    Ok(db)
}

/// `execution_captures` entity.
pub(crate) mod captures {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "execution_captures")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub execution_id: String,
        pub timestamp: DateTimeUtc,
        pub operation_type: String,
        pub lib_version: String,
        pub orchestrator_version: String,
        pub storage_path: String,
        #[sea_orm(column_type = "JsonBinary")]
        pub metadata: Json,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod migration {
    use sea_orm_migration::prelude::*;

    pub struct Migrator;

    #[async_trait::async_trait]
    impl MigratorTrait for Migrator {
        fn migrations() -> Vec<Box<dyn MigrationTrait>> {
            vec![Box::new(m0001::Migration), Box::new(m0002::Migration)]
        }
    }

    mod m0001 {
        use sea_orm_migration::prelude::*;

        #[derive(Iden)]
        enum Ec {
            #[iden = "execution_captures"]
            Table,
            ExecutionId,
            Timestamp,
            OperationType,
            SchemaVersion,
            StoragePath,
            Metadata,
        }

        pub struct Migration;

        impl MigrationName for Migration {
            fn name(&self) -> &str {
                "m0001_create_execution_captures"
            }
        }

        #[async_trait::async_trait]
        impl MigrationTrait for Migration {
            async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
                manager
                    .create_table(
                        Table::create()
                            .table(Ec::Table)
                            .if_not_exists()
                            .col(
                                ColumnDef::new(Ec::ExecutionId)
                                    .text()
                                    .not_null()
                                    .primary_key(),
                            )
                            .col(
                                ColumnDef::new(Ec::Timestamp)
                                    .timestamp_with_time_zone()
                                    .not_null(),
                            )
                            .col(ColumnDef::new(Ec::OperationType).text().not_null())
                            .col(ColumnDef::new(Ec::SchemaVersion).text().not_null())
                            .col(ColumnDef::new(Ec::StoragePath).text().not_null())
                            .col(ColumnDef::new(Ec::Metadata).json_binary().not_null())
                            .to_owned(),
                    )
                    .await?;

                // Indexes (incl. GIN on JSONB) via raw SQL — sea-query has no
                // portable GIN builder.
                let db = manager.get_connection();
                for sql in [
                    "CREATE INDEX IF NOT EXISTS idx_captures_timestamp \
                     ON execution_captures (timestamp)",
                    "CREATE INDEX IF NOT EXISTS idx_captures_operation \
                     ON execution_captures (operation_type, timestamp)",
                    "CREATE INDEX IF NOT EXISTS idx_captures_metadata \
                     ON execution_captures USING GIN (metadata)",
                ] {
                    db.execute_unprepared(sql).await?;
                }
                Ok(())
            }

            async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
                manager
                    .drop_table(Table::drop().table(Ec::Table).to_owned())
                    .await
            }
        }
    }

    /// Split `schema_version` into `lib_version` + `orchestrator_version`.
    /// Additive; no backfill (no pre-existing captures).
    mod m0002 {
        use sea_orm_migration::prelude::*;

        #[derive(Iden)]
        enum Ec {
            #[iden = "execution_captures"]
            Table,
            SchemaVersion,
            LibVersion,
            OrchestratorVersion,
        }

        pub struct Migration;

        impl MigrationName for Migration {
            fn name(&self) -> &str {
                "m0002_split_schema_version_into_lib_and_orchestrator"
            }
        }

        #[async_trait::async_trait]
        impl MigrationTrait for Migration {
            async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
                manager
                    .alter_table(
                        Table::alter()
                            .table(Ec::Table)
                            .drop_column(Ec::SchemaVersion)
                            .to_owned(),
                    )
                    .await?;
                manager
                    .alter_table(
                        Table::alter()
                            .table(Ec::Table)
                            .add_column(ColumnDef::new(Ec::LibVersion).text().not_null())
                            .to_owned(),
                    )
                    .await?;
                manager
                    .alter_table(
                        Table::alter()
                            .table(Ec::Table)
                            .add_column(ColumnDef::new(Ec::OrchestratorVersion).text().not_null())
                            .to_owned(),
                    )
                    .await?;

                let db = manager.get_connection();
                for sql in [
                    "CREATE INDEX IF NOT EXISTS idx_captures_lib_version \
                     ON execution_captures (lib_version)",
                    "CREATE INDEX IF NOT EXISTS idx_captures_orchestrator_version \
                     ON execution_captures (orchestrator_version)",
                ] {
                    db.execute_unprepared(sql).await?;
                }
                Ok(())
            }

            async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
                let db = manager.get_connection();
                for sql in [
                    "DROP INDEX IF EXISTS idx_captures_lib_version",
                    "DROP INDEX IF EXISTS idx_captures_orchestrator_version",
                ] {
                    db.execute_unprepared(sql).await?;
                }
                manager
                    .alter_table(
                        Table::alter()
                            .table(Ec::Table)
                            .drop_column(Ec::LibVersion)
                            .to_owned(),
                    )
                    .await?;
                manager
                    .alter_table(
                        Table::alter()
                            .table(Ec::Table)
                            .drop_column(Ec::OrchestratorVersion)
                            .to_owned(),
                    )
                    .await?;
                manager
                    .alter_table(
                        Table::alter()
                            .table(Ec::Table)
                            .add_column(ColumnDef::new(Ec::SchemaVersion).text().not_null())
                            .to_owned(),
                    )
                    .await
            }
        }
    }
}

/// Build the (lazy) SELECT for a query. Pure — unit-testable via
/// `.build(DatabaseBackend::Postgres)` without a database. Metadata keys are
/// sorted for deterministic SQL.
pub(crate) fn build_query(filter: &CaptureQuery) -> sea_orm::Select<captures::Entity> {
    use captures::Column as C;

    let mut q = captures::Entity::find();
    if let Some(id) = &filter.execution_id {
        q = q.filter(C::ExecutionId.eq(id.clone()));
    }
    if let Some(op) = &filter.operation_type {
        q = q.filter(C::OperationType.eq(op.clone()));
    }
    if let Some(lv) = &filter.lib_version {
        q = q.filter(C::LibVersion.eq(lv.clone()));
    }
    if let Some(ov) = &filter.orchestrator_version {
        q = q.filter(C::OrchestratorVersion.eq(ov.clone()));
    }
    if let Some(from) = filter.from_timestamp {
        q = q.filter(C::Timestamp.gte(from));
    }
    if let Some(to) = filter.to_timestamp {
        q = q.filter(C::Timestamp.lte(to));
    }
    let sorted: BTreeMap<_, _> = filter.metadata_filters.iter().collect();
    for (k, v) in sorted {
        // metadata @> '{"k":"v"}'::jsonb
        let json = serde_json::json!({ k: v });
        q = q.filter(Expr::col(C::Metadata).binary(
            PgBinOper::Contains,
            Expr::val(json).cast_as(Alias::new("jsonb")),
        ));
    }
    q = q.order_by_desc(C::Timestamp);
    if let Some(limit) = filter.limit {
        q = q.limit(limit as u64);
    }
    q
}

/// Insert one index row (idempotent on execution_id).
pub(crate) async fn pg_insert_index(
    db: &DatabaseConnection,
    capture: &ExecutionCapture,
    storage_path: &str,
) -> CaptureResult<()> {
    use sea_orm::sea_query::OnConflict;

    let metadata = serde_json::to_value(&capture.metadata)
        .map_err(|e| CaptureError::Serialization(e.to_string()))?;
    let am = captures::ActiveModel {
        execution_id: Set(capture.execution_id.clone()),
        timestamp: Set(capture.timestamp),
        operation_type: Set(capture.operation_type.clone()),
        lib_version: Set(capture.version.lib_version.clone()),
        orchestrator_version: Set(capture.version.orchestrator_version.clone()),
        storage_path: Set(storage_path.to_string()),
        metadata: Set(metadata),
    };

    match captures::Entity::insert(am)
        .on_conflict(
            OnConflict::column(captures::Column::ExecutionId)
                .do_nothing()
                .to_owned(),
        )
        .exec(db)
        .await
    {
        Ok(_) => Ok(()),
        // Conflict + DO NOTHING means no row inserted; treat as success.
        Err(DbErr::RecordNotInserted) => Ok(()),
        Err(e) => Err(CaptureError::Index(format!("Pg insert: {e}"))),
    }
}

/// Run a CaptureQuery and map rows to CaptureRef.
pub(crate) async fn pg_query(
    db: &DatabaseConnection,
    filter: &CaptureQuery,
) -> CaptureResult<Vec<CaptureRef>> {
    let rows = build_query(filter)
        .all(db)
        .await
        .map_err(|e| CaptureError::Index(format!("query: {e}")))?;

    rows.into_iter()
        .map(|m| {
            let metadata: HashMap<String, String> = serde_json::from_value(m.metadata)
                .map_err(|e| CaptureError::Index(e.to_string()))?;
            Ok(CaptureRef {
                execution_id: m.execution_id,
                timestamp: m.timestamp,
                operation_type: m.operation_type,
                version: Version {
                    lib_version: m.lib_version,
                    orchestrator_version: m.orchestrator_version,
                },
                metadata,
            })
        })
        .collect()
}

/// Look up the GCS storage path for an execution id, if indexed.
pub(crate) async fn pg_lookup_storage_path(
    db: &DatabaseConnection,
    execution_id: &str,
) -> CaptureResult<Option<String>> {
    let row = captures::Entity::find_by_id(execution_id.to_string())
        .one(db)
        .await
        .map_err(|e| CaptureError::Index(format!("fetch lookup: {e}")))?;
    Ok(row.map(|m| m.storage_path))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::{DatabaseBackend, QueryTrait};

    #[test]
    fn query_sql_all_filters() {
        let sql = build_query(&CaptureQuery {
            execution_id: Some("e1".into()),
            operation_type: Some("pricing".into()),
            from_timestamp: Some(chrono::Utc::now()),
            to_timestamp: Some(chrono::Utc::now()),
            lib_version: Some("1.2.3".into()),
            orchestrator_version: Some("0.9".into()),
            metadata_filters: HashMap::from([
                ("instrument_id".to_string(), "AAPL".to_string()),
                ("book".to_string(), "B1".to_string()),
            ]),
            limit: Some(100),
        })
        .build(DatabaseBackend::Postgres)
        .to_string();

        assert!(sql.contains("\"execution_id\" ="));
        assert!(sql.contains("\"operation_type\" ="));
        assert!(sql.contains("\"lib_version\" ="));
        assert!(sql.contains("\"orchestrator_version\" ="));
        assert!(sql.contains("\"timestamp\" >="));
        assert!(sql.contains("\"timestamp\" <="));
        assert!(sql.contains("@>"));
        assert!(sql.contains("CAST"));
        assert!(sql.contains("ORDER BY"));
        assert!(sql.contains("LIMIT 100"));
    }

    #[test]
    fn query_sql_empty_filter() {
        let sql = build_query(&CaptureQuery::default())
            .build(DatabaseBackend::Postgres)
            .to_string();
        assert!(sql.contains("FROM \"execution_captures\""));
        assert!(!sql.contains("LIMIT"));
        assert!(sql.contains("ORDER BY"));
    }
}
