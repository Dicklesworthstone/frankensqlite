#[allow(clippy::wildcard_imports)]
use super::*;

mod strict_integrity;

impl Connection {
    pub(super) async fn pragma_integrity_check_rows(
        &self,
        pragma: &fsqlite_ast::PragmaStatement,
    ) -> Result<Vec<Row>> {
        let quick = pragma.name.name.eq_ignore_ascii_case("quick_check");
        let max_errors = integrity_check_error_limit(pragma.value.as_ref());
        let scope = integrity_check_table_scope(pragma.value.as_ref());
        let mut failures = Vec::new();
        let mut remaining = max_errors;
        let namespace = pragma_schema_scope(pragma);
        let schema = match scope.as_deref() {
            Some(table) => self.integrity_table_database(table, namespace)?,
            None if namespace == PragmaSchemaScope::Temp => "temp".to_owned(),
            None => "main".to_owned(),
        };
        if is_builtin_schema(&schema) {
            self.collect_integrity_findings(&schema, quick, scope.as_deref(), &mut remaining, &mut failures)
                .await?;
        } else {
            self.with_attached_connection_async(&schema, async |child| {
                child.collect_integrity_findings(&schema, quick, scope.as_deref(), &mut remaining, &mut failures)
                    .await
            })
            .await?;
        }

        // Qualified attached PRAGMAs already delegate to their child Connection.
        // Unqualified whole-database checks must also visit every attachment;
        // a clean main database alone cannot establish an aggregate "ok" verdict.
        // A table argument is a partial check, not a request to inspect the
        // same table name (or unrelated corruption) in every attached schema.
        if pragma.name.schema.is_none() && scope.is_none() {
            // Stock visits main, TEMP and then the attached files in order.
            // TEMP has connection-local rows and no separate file to lock.
            if remaining > 0 && !self.temp_table_names.borrow().is_empty() {
                self.collect_integrity_findings("temp", quick, None, &mut remaining, &mut failures)
                    .await?;
            }
            let attached_schemas = self
                .attached_schemas
                .borrow()
                .all_schemas()
                .into_iter()
                .filter(|schema| !is_builtin_schema(schema))
                .map(str::to_owned)
                .collect::<Vec<_>>();
            for schema in attached_schemas {
                self.with_attached_connection_async(&schema, async |child| {
                    child.collect_integrity_findings(&schema, quick, None, &mut remaining, &mut failures)
                        .await
                })
                .await?;
            }
        }

        if !fsqlite_observability::metrics::metrics_disabled() {
            let registry = fsqlite_observability::metrics::global();
            if failures.is_empty() {
                registry.integrity_check_ok_total.inc();
            } else {
                registry.integrity_check_fail_total.inc();
            }
        }
        if failures.is_empty() {
            failures.push("ok".to_owned());
        }
        let mut rows = failures
            .into_iter()
            .map(|outcome| Row {
                values: vec![SqliteValue::Text(outcome.into())],
            })
            .collect::<Vec<_>>();
        // bd-7o1vu (GH#370), complement option (1): surface a legacy orphaned
        // `%_content` shadow on a CONTENTLESS FTS5 table as an informational
        // NOTE. The shadow is a well-formed table, so it never fails the
        // ok/error verdict above (the database stays integrity-CLEAN); the note
        // only makes the condition discoverable so a user knows the one-time
        // first-open migration will reclaim it. Appended AFTER the verdict, so
        // an oracle that reads the first row still observes "ok".
        for shadow in self.orphaned_fts5_content_shadow_names().into_iter().filter(|shadow| {
            schema == "main" && scope.as_deref().is_none_or(|table| {
                shadow.eq_ignore_ascii_case(table)
                    || shadow.strip_suffix("_content").is_some_and(|name| name.eq_ignore_ascii_case(table))
            })
        }) {
            rows.push(Row {
                values: vec![SqliteValue::Text(
                    format!(
                        "note: orphaned FTS5 contentless content shadow table {shadow} \
                         (reclaimable; the one-time first-open migration drops it)"
                    )
                    .into(),
                )],
            });
        }
        Ok(rows)
    }

    /// The database whose `table` a check in `scope` is about.
    pub(super) fn integrity_table_database(
        &self,
        table: &str,
        scope: PragmaSchemaScope,
    ) -> Result<String> {
        let contains = |conn: &Self, local_scope| {
            conn.table_exists_for_scope(table, local_scope)
                || conn.view_index_for_scope(table, local_scope).is_some()
        };
        if scope != PragmaSchemaScope::Main
            && (contains(self, PragmaSchemaScope::Temp)
                || canonical_sqlite_temp_schema_name(table).is_some()
                || (scope == PragmaSchemaScope::Temp && is_sqlite_schema_name(table)))
        {
            return Ok("temp".to_owned());
        }
        if scope != PragmaSchemaScope::Temp
            && (is_sqlite_schema_name(table) || contains(self, PragmaSchemaScope::Main))
        {
            return Ok("main".to_owned());
        }
        if scope == PragmaSchemaScope::Unqualified {
            let children = self.attached_connections.borrow();
            for alias in self.attached_schemas.borrow().all_schemas() {
                if let Some(child) = children.get(&attached_schema_key(alias))
                    && contains(child, PragmaSchemaScope::Main)
                {
                    return Ok(alias.to_owned());
                }
            }
        }
        let name = match scope {
            PragmaSchemaScope::Main => format!("main.{table}"),
            PragmaSchemaScope::Temp => format!("temp.{table}"),
            PragmaSchemaScope::Unqualified => table.to_owned(),
        };
        Err(FrankenError::NoSuchTable { name })
    }

    async fn collect_integrity_findings(
        &self,
        schema: &str,
        quick: bool,
        scope: Option<&str>,
        remaining: &mut usize,
        rows: &mut Vec<String>,
    ) -> Result<()> {
        if *remaining == 0 {
            // SQLite still opens a reader on every database named by the
            // unqualified check. A capped report cannot hide a locked file.
            return self.with_integrity_txn(async |_, _| Ok(())).await;
        }
        let mut reports = IntegrityCheckReports {
            limit: *remaining,
            ..Default::default()
        };
        // TEMP uses connection-local memory roots. Their numeric identifiers
        // do not address pages in the main pager.
        let temp = schema == "temp";
        let structural = if temp {
            Ok(())
        } else {
            self.validate_database_integrity_reporting(quick, scope, &mut reports).await
        };
        if let Err(error) = &structural && check_was_cut_short(error) {
            return structural;
        }
        if !reports.findings.is_empty() {
            // At the limit the error is the last rowid already recorded. A
            // different structural failure before the limit belongs to the
            // same grouped SQL row as the preceding rowid findings.
            if reports.findings.len() < *remaining && let Err(error) = &structural {
                reports.findings.push(error.to_string());
            }
            *remaining -= reports.findings.len();
            rows.push(format!("*** in database {schema} ***\n{}", reports.findings.join("\n")));
            // Ordering errors alone leave the completed tree walk readable.
            // SQLite spends any remaining budget on stored row constraints.
            if *remaining == 0 || structural.is_err() {
                return Ok(());
            }
        }
        if structural.is_ok() {
            let n = reports.index_findings.len().min(*remaining);
            rows.extend(reports.index_findings.into_iter().take(n));
            *remaining -= n;
            if *remaining == 0 {
                return Ok(());
            }
        }
        let result = match structural {
            Err(error) => Err(error),
            Ok(()) => self.integrity_check_row_constraints(scope, *remaining, temp).await,
        };
        // Full-text tables come last, as in stock. A TEMP one has no pages in
        // the main pager to read.
        #[cfg(feature = "ext-fts5")]
        let result = match result {
            Ok(mut findings) if !temp && findings.len() < *remaining => {
                let budget = *remaining - findings.len();
                findings.extend(self.integrity_check_fts5_tables(schema, scope, budget).await?);
                Ok(findings)
            }
            other => other,
        };
        match result {
            Ok(findings) => {
                *remaining -= findings.len();
                rows.extend(findings);
            }
            Err(error) if check_was_cut_short(&error) => return Err(error),
            Err(error) => {
                *remaining -= 1;
                rows.push(if schema == "main" {
                    error.to_string()
                } else {
                    format!("*** in database {schema} ***\n{error}")
                });
            }
        }
        Ok(())
    }

    /// bd-fjieg.4: stock `integrity_check` and `quick_check` both verify every
    /// stored row against its table's NOT NULL and CHECK constraints, reporting
    /// `NULL value in T.C` per violated column and at most one
    /// `CHECK constraint failed in T` per row. The scan asks each constrained
    /// table for its violating rows only, reading short records through their
    /// column defaults and evaluating CHECK exactly as a write does (a NULL
    /// result passes). STRICT tables additionally verify stored datatypes,
    /// including nullable columns and generated columns, in the same scan.
    async fn integrity_check_row_constraints(
        &self,
        only_table: Option<&str>,
        budget: usize,
        temp: bool,
    ) -> Result<Vec<String>> {
        let local = if temp { PragmaSchemaScope::Temp } else { PragmaSchemaScope::Main };
        let tables = self.pragma_table_schemas_for_scope(local);
        let mut reports = Vec::new();
        for table in tables.iter() {
            if reports.len() >= budget {
                break;
            }
            if (!temp && table.root_page <= 0)
                || only_table.is_some_and(|name| !table.name.eq_ignore_ascii_case(name))
            {
                continue;
            }
            let primary_key = if table.without_rowid || table.strict {
                table.primary_key_constraints.first().cloned().unwrap_or_default()
            } else {
                Vec::new()
            };
            let not_null: Vec<&str> = table
                .columns
                .iter()
                .filter(|column| {
                    !column.is_ipk
                        && (column.notnull
                            || primary_key
                                .iter()
                                .any(|key| key.eq_ignore_ascii_case(&column.name)))
                })
                .map(|column| column.name.as_str())
                .collect();
            let strict_types = self.integrity_check_strict_type_predicates(table, local).await?;
            // bd-hja9y: stock SQLite's `PRAGMA integrity_check` / `quick_check`
            // suppresses CHECK verification while `SQLITE_IgnoreChecks` is ON
            // (`sqlite3.c`: `if( pTab->pCheck && (db->flags & SQLITE_IgnoreChecks)==0 )`),
            // while still checking NOT NULL and STRICT types.
            let check_constraints = if self.pragma_state.borrow().ignore_check_constraints {
                &[][..]
            } else {
                table.check_constraints.as_slice()
            };
            if not_null.is_empty()
                && strict_types.is_empty()
                && check_constraints.is_empty()
            {
                continue;
            }
            let predicates: Vec<String> = not_null
                .iter()
                // IS NULL can be folded to false from the very NOT NULL
                // declaration whose stored rows we are trying to validate.
                .map(|column| format!("typeof({}) = 'null'", quote_identifier(column)))
                .chain(strict_types.iter().map(|(predicate, _)| predicate.clone()))
                .chain(
                    check_constraints
                        .iter()
                        .map(|check| format!("NOT ({})", check_sql_for_row_scan(&check.expr))),
                )
                .collect();
            let sql = format!(
                "SELECT {} FROM {} NOT INDEXED WHERE {} LIMIT {}",
                predicates.join(", "),
                pragma_qualified_relation(local, &table.name),
                predicates
                    .iter()
                    .map(|predicate| format!("({predicate})"))
                    .collect::<Vec<_>>()
                    .join(" OR "),
                budget - reports.len()
            );
            let is_true = |value: &SqliteValue| matches!(value, SqliteValue::Integer(1));
            for row in self.query(&sql).await? {
                let (nulls, remaining) = row.values().split_at(not_null.len());
                let (types, checks) = remaining.split_at(strict_types.len());
                for (column, value) in not_null.iter().zip(nulls) {
                    if is_true(value) {
                        reports.push(format!("NULL value in {}.{column}", table.name));
                    }
                }
                for ((_, diagnostic), value) in strict_types.iter().zip(types) {
                    if is_true(value) {
                        reports.push(diagnostic.clone());
                    }
                }
                if checks.iter().any(is_true) {
                    reports.push(format!("CHECK constraint failed in {}", table.name));
                }
            }
        }
        reports.truncate(budget);
        Ok(reports)
    }

    pub(super) async fn pragma_wal_checkpoint_rows(
        &self,
        pragma: &fsqlite_ast::PragmaStatement,
    ) -> Result<Vec<Row>> {
        let mode = match &pragma.value {
            Some(value) => checkpoint_mode_argument(value),
            None => Some(
                self.checkpoint_schedule_override_mode()
                    .unwrap_or(CheckpointMode::Passive),
            ),
        };

        // TEMP objects are connection-local and not pager/WAL-backed in
        // FrankenSQLite. A qualified TEMP checkpoint therefore has SQLite's
        // standard non-WAL sentinel and must not checkpoint `main` by accident.
        if pragma
            .name
            .schema
            .as_deref()
            .is_some_and(|schema| schema.eq_ignore_ascii_case("temp"))
        {
            return Ok(vec![Row {
                values: [0, -1, -1].into_iter().map(SqliteValue::Integer).collect(),
            }]);
        }

        let mut primary = self.pragma_wal_checkpoint_database(mode).await?;

        // SQLite interprets an unqualified wal_checkpoint as "all schemas".
        // Result counts come from the first database (main), while SQLITE_BUSY
        // is aggregated across every checkpointed database. Attached databases
        // are separate child Connections here, so fan out in attach order and
        // retain main's log/backfill values.
        if pragma.name.schema.is_none() {
            let attached_schemas = self
                .attached_schemas
                .borrow()
                .all_schemas()
                .into_iter()
                .filter(|schema| !is_builtin_schema(schema))
                .map(str::to_owned)
                .collect::<Vec<_>>();
            for schema in attached_schemas {
                let attached = self
                    .with_attached_connection_async(&schema, async |child| {
                        child.pragma_wal_checkpoint_database(mode).await
                    })
                    .await?;
                primary[0] = primary[0].max(attached[0]);
            }
        }

        Ok(vec![Row {
            values: primary
                .into_iter()
                .map(SqliteValue::Integer)
                .collect::<Vec<_>>(),
        }])
    }

    /// Checkpoint this database, or only count its frames without a `mode`.
    async fn pragma_wal_checkpoint_database(
        &self,
        mode: Option<CheckpointMode>,
    ) -> Result<[i64; 3]> {
        // SQLite returns the sentinel tuple instead of erroring when the
        // database is not in WAL mode, as none in memory is. The WAL behind a
        // shared one is this engine's own affair, checkpointed as it grows.
        if self.pager.journal_mode() != JournalMode::Wal || self.is_shared_memory() {
            return Ok([0, -1, -1]);
        }
        let cx = self.op_cx()?;
        let Some(mode) = mode else {
            // Between transactions the WAL may have grown since the last look.
            let mut busy = false;
            if !self.in_transaction.get() {
                self.invalidate_cached_write_txn(&cx).await;
                self.invalidate_cached_read_snapshot(&cx).await;
                match self.pager.refresh_published_snapshot(&cx).await {
                    Ok(_) => {}
                    Err(FrankenError::Busy | FrankenError::BusyRecovery) => busy = true,
                    Err(error) => return Err(error),
                }
            }
            let frames = self.pager.wal_frame_count(&cx).await;
            let copied = self.pager.wal_backfilled_frame_count(&cx).await;
            let count = |frames: usize| i64::try_from(frames).unwrap_or(i64::MAX);
            return Ok([i64::from(busy), count(frames), count(copied)]);
        };
        if self.wal_checkpoint_blocked_by_active_concurrent_txns() {
            let log_frames =
                i64::try_from(self.pager.wal_frame_count(&cx).await).unwrap_or(i64::MAX);
            // bd-s4lco: an open transaction pins frames the way a stock
            // reader does. A PASSIVE checkpoint stopped by readers is not
            // busy in stock (`0|log|done`); FULL, RESTART and TRUNCATE are.
            return Ok([i64::from(mode != CheckpointMode::Passive), log_frames, 0]);
        }

        self.invalidate_cached_write_txn(&cx).await;
        self.invalidate_cached_read_snapshot(&cx).await;
        let checkpoint_metrics_before = fsqlite_wal::GLOBAL_WAL_METRICS.snapshot();
        let result = match self.pager.checkpoint(&cx, mode).await {
            Ok(result) => result,
            // GH#399: another process owns the checkpoint fence right now.
            // `sqlite3_wal_checkpoint_v2` reports that as SQLITE_BUSY without
            // consulting the busy handler, and the PRAGMA surfaces it as
            // `busy = 1` with nothing checkpointed rather than as an error, so
            // peers closing at the same moment do not fail each other's
            // close-time checkpoints.
            //
            // bd-s4lco: the same holds when a peer's WAL reset or index
            // recovery lands between this checkpoint's index binds, which the
            // pager answers with BusyRecovery. Stock's checkpoint never
            // returns SQLITE_BUSY_RECOVERY: an index it cannot read under the
            // checkpoint lock is plain SQLITE_BUSY, so the row is `busy = 1`.
            Err(FrankenError::Busy | FrankenError::BusyRecovery) => {
                let log_frames =
                    i64::try_from(self.pager.wal_frame_count(&cx).await).unwrap_or(i64::MAX);
                return Ok([1, log_frames, 0]);
            }
            Err(error) => return Err(error),
        };
        // GH #384: the pager refreshed its durable WAL horizon while holding
        // the checkpoint fence. Carry that horizon into the process-shared
        // MVCC clock before a later BEGIN is compared with CommitIndex.
        self.align_commit_clock_floor(self.pager.published_snapshot().visible_commit_seq);
        let checkpoint_metrics_after = fsqlite_wal::GLOBAL_WAL_METRICS.snapshot();
        let checkpoint_duration_us = checkpoint_metrics_after
            .checkpoint_duration_us_total
            .saturating_sub(checkpoint_metrics_before.checkpoint_duration_us_total);
        self.checkpoint_advisor_note_checkpoint(mode, &result, checkpoint_duration_us);

        Ok(checkpoint_result_row(mode, &result))
    }
}

/// Translate successful pager execution into SQLite's checkpoint status row.
/// A PASSIVE checkpoint may stop at a reader's horizon without being busy;
/// failure to acquire the checkpoint lock is handled separately above.
fn checkpoint_result_row(
    mode: CheckpointMode,
    result: &fsqlite_pager::CheckpointResult,
) -> [i64; 3] {
    let reset_requested = matches!(mode, CheckpointMode::Restart | CheckpointMode::Truncate);
    let reset_completed = result.wal_was_reset
        && (mode != CheckpointMode::Truncate || result.effective_mode == CheckpointMode::Truncate);
    let blocked_by_readers = mode != CheckpointMode::Passive
        && (!result.completed || (reset_requested && result.total_frames > 0 && !reset_completed));

    // The pager records pre-checkpoint work for its metrics. SQLite instead
    // reports the *post-truncation* log and backfill counts. RESTART retains
    // its counts, and a safety downgrade must not pretend it truncated a WAL.
    if mode == CheckpointMode::Truncate && !blocked_by_readers && reset_completed {
        return [0, 0, 0];
    }
    [
        i64::from(blocked_by_readers),
        i64::from(result.total_frames),
        i64::from(result.frames_backfilled),
    ]
}

fn integrity_check_error_limit(value: Option<&fsqlite_ast::PragmaValue>) -> usize {
    let Some(value) = value else {
        return 100;
    };
    let expr = match value {
        fsqlite_ast::PragmaValue::Assign(expr) | fsqlite_ast::PragmaValue::Call(expr) => expr,
    };
    // SQLite reads the integer token's magnitude even when it has a sign.
    let expr = match expr {
        Expr::UnaryOp {
            op: UnaryOp::Plus | UnaryOp::Negate,
            expr,
            ..
        } => expr.as_ref(),
        _ => expr,
    };
    match expr {
        Expr::Literal(Literal::Integer(limit), _) if *limit != 0 => {
            usize::try_from(limit.unsigned_abs()).unwrap_or(usize::MAX)
        }
        _ => 100,
    }
}

/// Whether an integrity check stopped for a reason that says nothing about the
/// database: a lock, or an interrupted statement. It then ends the statement,
/// and is not one of its findings.
pub(super) fn check_was_cut_short(error: &FrankenError) -> bool {
    error.is_transient() || matches!(error, FrankenError::Abort | FrankenError::Interrupt)
}

/// `PRAGMA integrity_check(T)` / `('T')` limits the check to one table.
pub(super) fn integrity_check_table_scope(value: Option<&fsqlite_ast::PragmaValue>) -> Option<String> {
    let (fsqlite_ast::PragmaValue::Assign(expr) | fsqlite_ast::PragmaValue::Call(expr)) = value?;
    match expr {
        Expr::Column(col_ref, _) if col_ref.table.is_none() => Some(col_ref.column.to_string()),
        Expr::Literal(Literal::String(name), _) => Some(name.clone()),
        _ => None,
    }
}

/// The checkpoint that `PRAGMA wal_checkpoint` is asked for, or `None` for NOOP,
/// which only counts frames. Any word that is no mode means PASSIVE, as in SQLite.
fn checkpoint_mode_argument(value: &fsqlite_ast::PragmaValue) -> Option<CheckpointMode> {
    let (fsqlite_ast::PragmaValue::Assign(expr) | fsqlite_ast::PragmaValue::Call(expr)) = value;
    match fsqlite_vdbe::pragma::checkpoint_argument(expr).as_str() {
        "noop" => None,
        "full" => Some(CheckpointMode::Full),
        "restart" => Some(CheckpointMode::Restart),
        "truncate" => Some(CheckpointMode::Truncate),
        _ => Some(CheckpointMode::Passive),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn corrupt_integrity_test_root(conn: &Connection) -> Result<()> {
        let root_page = conn
            .schema
            .borrow()
            .iter()
            .find(|table| table.name.eq_ignore_ascii_case("t"))
            .map(|table| table.root_page)
            .expect("fixture table root");
        let cx = conn.op_cx()?;
        if conn.retained_autocommit_txn.borrow().is_some() {
            conn.flush_retained_autocommit_txn(&cx).await?;
        }
        conn.invalidate_cached_write_txn(&cx).await;
        conn.invalidate_cached_read_snapshot(&cx).await;
        let mut txn = conn.pager.begin(&cx, TransactionMode::Immediate).await?;
        let page_no = PageNumber::new(u32::try_from(root_page).unwrap()).unwrap();
        let mut page = txn.get_page(&cx, page_no).await?.into_vec();
        assert_eq!(page[0], 0x0D, "fixture must start as a table leaf");
        page[0] = 0xFF;
        txn.write_page(&cx, page_no, &page).await?;
        txn.commit(&cx).await
    }

    fn assert_integrity_ok(rows: &[Row]) {
        assert_eq!(rows.len(), 1, "clean databases return one verdict");
        assert_eq!(rows[0].values(), &[SqliteValue::Text("ok".into())]);
    }

    #[test]
    fn unqualified_integrity_checks_report_attached_corruption() {
        asupersync::test_utils::run_test(|| async {
            let conn = Connection::open(":memory:").await.unwrap();
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);")
                .await
                .unwrap();
            for schema in ["good", "bad_first", "bad_second"] {
                conn.execute(&format!("ATTACH DATABASE ':memory:' AS {schema};"))
                    .await
                    .unwrap();
                conn.execute(&format!(
                    "CREATE TABLE {schema}.t(id INTEGER PRIMARY KEY, v TEXT); \
                     INSERT INTO {schema}.t VALUES (1, 'payload');"
                ))
                .await
                .unwrap();
            }
            for pragma in ["integrity_check", "quick_check"] {
                assert_integrity_ok(&conn.query(&format!("PRAGMA {pragma};")).await.unwrap());
                let prepared = conn.prepare(&format!("PRAGMA {pragma};")).await.unwrap();
                assert_integrity_ok(&prepared.query().await.unwrap());
            }
            for schema in ["bad_first", "bad_second"] {
                conn.with_attached_connection_async(schema, async |child| {
                    corrupt_integrity_test_root(child).await
                })
                .await
                .unwrap();
            }

            for pragma in ["integrity_check", "quick_check"] {
                for schema in ["main", "good"] {
                    assert_integrity_ok(
                        &conn
                            .query(&format!("PRAGMA {schema}.{pragma};"))
                            .await
                            .unwrap(),
                    );
                }
                // Establish actual corruption before testing aggregate dispatch.
                for schema in ["bad_first", "bad_second"] {
                    let rows = conn
                        .query(&format!("PRAGMA {schema}.{pragma};"))
                        .await
                        .unwrap();
                    assert_eq!(rows.len(), 1);
                    let SqliteValue::Text(message) = &rows[0].values()[0] else {
                        panic!("expected corruption diagnostic");
                    };
                    assert!(message.contains("invalid B-tree page type"), "{message}");
                }
                for prepared in [false, true] {
                    for (argument, expected_count) in [
                        ("", 2),
                        ("(1)", 1),
                        ("(2)", 2),
                        ("(0)", 2),
                        ("(-1)", 1),
                        ("(+1)", 1),
                    ] {
                        let sql = format!("PRAGMA {pragma}{argument};");
                        let rows = if prepared {
                            conn.prepare(&sql).await.unwrap().query().await.unwrap()
                        } else {
                            conn.query(&sql).await.unwrap()
                        };
                        assert_eq!(
                            rows.len(),
                            expected_count,
                            "{sql} prepared={prepared} must apply one shared error budget: {rows:?}"
                        );
                        // FrankenSQLite's existing validator returns one diagnostic
                        // per database, including for hard B-tree corruption. This
                        // guards traversal, not stock's hard-error sequencing.
                        for (row, schema) in rows.iter().zip(["bad_first", "bad_second"]) {
                            let SqliteValue::Text(message) = &row.values()[0] else {
                                panic!("expected corruption diagnostic");
                            };
                            assert!(
                                message.starts_with(&format!("*** in database {schema} ***\n")),
                                "{message}"
                            );
                            assert!(message.contains("invalid B-tree page type"), "{message}");
                        }
                    }
                }
            }
        });
    }

    #[test]
    fn qualified_integrity_checks_do_not_visit_corrupt_main() {
        asupersync::test_utils::run_test(|| async {
            let conn = Connection::open(":memory:").await.unwrap();
            conn.execute(
                "CREATE TABLE t(id INTEGER PRIMARY KEY); \
                 INSERT INTO t VALUES (1); \
                 ATTACH DATABASE ':memory:' AS aux; \
                 CREATE TABLE aux.t(id INTEGER PRIMARY KEY);",
            )
            .await
            .unwrap();
            corrupt_integrity_test_root(&conn).await.unwrap();
            for pragma in ["integrity_check", "quick_check"] {
                assert_integrity_ok(&conn.query(&format!("PRAGMA aux.{pragma};")).await.unwrap());
                for scope in ["", "main."] {
                    let rows = conn
                        .query(&format!("PRAGMA {scope}{pragma};"))
                        .await
                        .unwrap();
                    assert_eq!(rows.len(), 1);
                    let SqliteValue::Text(message) = &rows[0].values()[0] else {
                        panic!("expected corruption diagnostic");
                    };
                    assert!(message.contains("invalid B-tree page type"), "{message}");
                }
            }
        });
    }

    #[test]
    fn stock_integrity_checks_visit_attached_schemas() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "ATTACH DATABASE ':memory:' AS aux; \
             ATTACH DATABASE ':memory:' AS aux_second; \
             CREATE TABLE aux.t(v INTEGER CHECK(v > 0)); \
             CREATE TABLE aux_second.t(v INTEGER CHECK(v > 0)); \
             PRAGMA ignore_check_constraints=ON; \
             INSERT INTO aux.t VALUES(-1); \
             INSERT INTO aux_second.t VALUES(-1); \
             PRAGMA ignore_check_constraints=OFF;",
        )
        .unwrap();
        for pragma in ["integrity_check", "quick_check"] {
            let main: String = conn
                .query_row(&format!("PRAGMA main.{pragma};"), [], |row| row.get(0))
                .unwrap();
            assert_eq!(main, "ok");
            for scope in ["", "aux."] {
                let report: String = conn
                    .query_row(&format!("PRAGMA {scope}{pragma};"), [], |row| row.get(0))
                    .unwrap();
                assert!(report.contains("CHECK constraint failed"), "{report}");
            }
            for (argument, expected_count) in [
                ("", 2),
                ("(1)", 1),
                ("(2)", 2),
                ("(0)", 2),
                ("(-1)", 1),
                ("(+1)", 1),
            ] {
                let sql = format!("PRAGMA {pragma}{argument};");
                let mut statement = conn.prepare(&sql).unwrap();
                let reports = statement
                    .query_map([], |row| row.get::<_, String>(0))
                    .unwrap()
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .unwrap();
                assert_eq!(reports.len(), expected_count, "{sql}: {reports:?}");
                assert!(
                    reports
                        .iter()
                        .all(|report| report.contains("CHECK constraint failed"))
                );
            }
        }
    }

    /// bd-fjieg.4: stored rows that violate NOT NULL or CHECK are reported
    /// exactly as stock reports them, by both integrity_check and quick_check.
    #[test]
    fn integrity_checks_report_stored_not_null_and_check_violations_like_stock() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("constraints.db");
        {
            let stock = rusqlite::Connection::open(&path).unwrap();
            stock
                .execute_batch(
                    "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT, b INT, c INT DEFAULT 5);
                     INSERT INTO t(id, a, b) VALUES(1,'x',1),(2,NULL,-2),(3,NULL,-3),(4,'w',4);
                     CREATE TABLE u(p INT, q INT);
                     INSERT INTO u VALUES(NULL, 1),(7, 'abc');
                     CREATE TABLE w(k TEXT, v INT, PRIMARY KEY(k)) WITHOUT ROWID;
                     INSERT INTO w VALUES('a', 1),('b', 20);
                     CREATE TABLE clean(x INT NOT NULL CHECK(x > 0));
                     INSERT INTO clean VALUES(1);
                     PRAGMA writable_schema=ON;
                     UPDATE sqlite_schema SET sql='CREATE TABLE t(id INTEGER PRIMARY KEY, \
                         a TEXT NOT NULL, b INT CHECK(b>0), c INT DEFAULT 5 CHECK(c<5))'
                         WHERE name='t';
                     UPDATE sqlite_schema SET sql='CREATE TABLE u(p INT NOT NULL, q INT, \
                         CONSTRAINT q_not_one CHECK(q<>1), CHECK(q>0))' WHERE name='u';
                     UPDATE sqlite_schema SET sql='CREATE TABLE w(k TEXT, v INT CHECK(v<10), \
                         PRIMARY KEY(k)) WITHOUT ROWID' WHERE name='w';",
                )
                .unwrap();
        }
        let stock_reports = |sql: &str| -> Vec<String> {
            let stock = rusqlite::Connection::open(&path).unwrap();
            let mut statement = stock.prepare(sql).unwrap();
            let mut reports = statement
                .query_map([], |row| row.get::<_, String>(0))
                .unwrap()
                .collect::<std::result::Result<Vec<_>, _>>()
                .unwrap();
            reports.sort();
            reports
        };
        let cases = [
            "PRAGMA integrity_check;",
            "PRAGMA quick_check;",
            "PRAGMA integrity_check(t);",
            "PRAGMA quick_check('w');",
            "PRAGMA integrity_check(clean);",
            "PRAGMA integrity_check(3);",
        ];
        let expected: Vec<Vec<String>> = cases.iter().map(|sql| stock_reports(sql)).collect();
        assert_eq!(expected[0].len(), 9, "fixture: {:?}", expected[0]);
        asupersync::test_utils::run_test(|| async {
            let conn = Connection::open(path.to_str().unwrap()).await.unwrap();
            for (sql, expected) in cases.iter().zip(&expected) {
                let mut reports: Vec<String> = conn
                    .query(sql)
                    .await
                    .unwrap()
                    .iter()
                    .map(|row| match &row.values()[0] {
                        SqliteValue::Text(text) => text.to_string(),
                        other => panic!("{sql}: non-text report {other:?}"),
                    })
                    .collect();
                reports.sort();
                if sql.contains("(3)") {
                    // Stock visits tables in hash order; only the cap is shared.
                    assert_eq!(reports.len(), expected.len(), "{sql}: {reports:?}");
                } else {
                    assert_eq!(&reports, expected, "{sql}");
                }
            }
            conn.close().await.unwrap();
        });
    }

    #[test]
    fn unqualified_wal_checkpoint_truncates_attached_wal() {
        asupersync::test_utils::run_test(|| async {
            let dir = tempfile::tempdir().unwrap();
            let main_path = dir.path().join("main.db");
            let aux_path = dir.path().join("aux.db");
            let conn = Connection::open(main_path.to_str().unwrap()).await.unwrap();

            conn.execute("PRAGMA journal_mode=WAL;").await.unwrap();
            conn.execute(&format!(
                "ATTACH DATABASE '{}' AS aux;",
                aux_path.to_string_lossy().replace('\'', "''")
            ))
            .await
            .unwrap();
            conn.execute("PRAGMA aux.journal_mode=WAL;").await.unwrap();
            conn.execute("CREATE TABLE main_t(id INTEGER PRIMARY KEY, v TEXT);")
                .await
                .unwrap();
            conn.execute("CREATE TABLE aux.aux_t(id INTEGER PRIMARY KEY, v TEXT);")
                .await
                .unwrap();
            conn.execute("INSERT INTO main_t VALUES (1, 'main');")
                .await
                .unwrap();
            conn.execute("INSERT INTO aux.aux_t VALUES (1, 'aux');")
                .await
                .unwrap();

            let aux_frames_before = conn
                .with_attached_connection_async("aux", async |child| {
                    let cx = child.op_cx()?;
                    Ok(child.pager.wal_frame_count(&cx).await)
                })
                .await
                .unwrap();
            assert!(
                aux_frames_before > 0,
                "test requires a non-empty auxiliary WAL"
            );

            conn.query("PRAGMA wal_checkpoint(TRUNCATE);")
                .await
                .unwrap();

            let aux_frames_after = conn
                .with_attached_connection_async("aux", async |child| {
                    let cx = child.op_cx()?;
                    Ok(child.pager.wal_frame_count(&cx).await)
                })
                .await
                .unwrap();
            assert_eq!(aux_frames_after, 0, "unqualified checkpoint must visit aux");
        });
    }

    #[test]
    fn temp_wal_checkpoint_does_not_checkpoint_main() {
        asupersync::test_utils::run_test(|| async {
            let dir = tempfile::tempdir().unwrap();
            let main_path = dir.path().join("main.db");
            let conn = Connection::open(main_path.to_str().unwrap()).await.unwrap();

            conn.execute("PRAGMA journal_mode=WAL;").await.unwrap();
            conn.execute("CREATE TABLE main_t(id INTEGER PRIMARY KEY);")
                .await
                .unwrap();
            conn.execute("INSERT INTO main_t DEFAULT VALUES;")
                .await
                .unwrap();

            let cx = conn.op_cx().unwrap();
            let main_frames_before = conn.pager.wal_frame_count(&cx).await;
            assert!(main_frames_before > 0, "test requires a non-empty main WAL");

            let rows = conn
                .query("PRAGMA temp.wal_checkpoint(TRUNCATE);")
                .await
                .unwrap();
            let row = rows.first().expect("checkpoint returns one result row");
            assert_eq!(
                row.values,
                vec![
                    SqliteValue::Integer(0),
                    SqliteValue::Integer(-1),
                    SqliteValue::Integer(-1),
                ]
            );
            assert_eq!(
                conn.pager.wal_frame_count(&cx).await,
                main_frames_before,
                "TEMP checkpoint must not mutate main's WAL"
            );
        });
    }

    #[test]
    fn checkpoint_status_distinguishes_passive_progress_from_busy() {
        for mode in [
            CheckpointMode::Passive,
            CheckpointMode::Full,
            CheckpointMode::Restart,
            CheckpointMode::Truncate,
        ] {
            let result = fsqlite_pager::CheckpointResult {
                total_frames: 4,
                frames_backfilled: 3,
                completed: false,
                wal_was_reset: false,
                requested_mode: mode,
                effective_mode: mode,
            };
            let expected_busy = i64::from(mode != CheckpointMode::Passive);
            assert_eq!(checkpoint_result_row(mode, &result), [expected_busy, 4, 3]);
        }
    }

    #[test]
    fn checkpoint_status_preserves_unfinished_reset_and_downgrade() {
        for mode in [CheckpointMode::Restart, CheckpointMode::Truncate] {
            let mut result = fsqlite_pager::CheckpointResult {
                total_frames: 4,
                frames_backfilled: 4,
                completed: true,
                wal_was_reset: false,
                requested_mode: mode,
                effective_mode: CheckpointMode::Passive,
            };
            assert_eq!(checkpoint_result_row(mode, &result), [1, 4, 4]);
            // A completed RESTART still does not satisfy requested TRUNCATE.
            result.wal_was_reset = true;
            result.effective_mode = CheckpointMode::Restart;
            let expected = if mode == CheckpointMode::Truncate {
                [1, 4, 4]
            } else {
                [0, 4, 4]
            };
            assert_eq!(checkpoint_result_row(mode, &result), expected);
        }
    }

    #[test]
    fn checkpoint_status_zeros_only_successful_truncate_counts() {
        for frames in [0, 4, u32::MAX] {
            for mode in [
                CheckpointMode::Passive,
                CheckpointMode::Full,
                CheckpointMode::Restart,
                CheckpointMode::Truncate,
            ] {
                let result = fsqlite_pager::CheckpointResult {
                    total_frames: frames,
                    frames_backfilled: frames,
                    completed: true,
                    wal_was_reset: matches!(mode, CheckpointMode::Restart | CheckpointMode::Truncate),
                    requested_mode: mode,
                    effective_mode: mode,
                };
                let expected = if mode == CheckpointMode::Truncate {
                    [0, 0, 0]
                } else {
                    [0, i64::from(frames), i64::from(frames)]
                };
                assert_eq!(checkpoint_result_row(mode, &result), expected);
            }
        }
    }

    #[test]
    fn stock_checkpoint_reader_pin_and_truncate_status() {
        // Keep the stock fixture separate from native fixtures: two SQLite
        // implementations must not share a file in the same process.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stock-checkpoint.db");
        let writer = rusqlite::Connection::open(&path).unwrap();
        writer
            .execute_batch(
                "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; \
                 PRAGMA busy_timeout=0; CREATE TABLE t(id INTEGER PRIMARY KEY); \
                 INSERT INTO t VALUES(1);",
            )
            .unwrap();
        let reader = rusqlite::Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN;").unwrap();
        let pinned: i64 = reader
            .query_row("SELECT count(*) FROM t", [], |row| row.get(0))
            .unwrap();
        assert_eq!(pinned, 1);
        writer.execute_batch("INSERT INTO t VALUES(2);").unwrap();
        for (mode, expected_busy) in [
            ("PASSIVE", 0),
            ("FULL", 1),
            ("RESTART", 1),
            ("TRUNCATE", 1),
        ] {
            let status: [i64; 3] = writer
                .query_row(&format!("PRAGMA main.wal_checkpoint({mode});"), [], |row| {
                    Ok([row.get(0)?, row.get(1)?, row.get(2)?])
                })
                .unwrap();
            assert_eq!(status[0], expected_busy, "{mode}: {status:?}");
            assert!(status[2] >= 0 && status[2] < status[1], "{mode}: {status:?}");
        }
        reader.execute_batch("ROLLBACK;").unwrap();
        let restarted: [i64; 3] = writer
            .query_row("PRAGMA main.wal_checkpoint(RESTART);", [], |row| {
                Ok([row.get(0)?, row.get(1)?, row.get(2)?])
            })
            .unwrap();
        assert_eq!(restarted[0], 0);
        assert!(restarted[1] > 0);
        assert_eq!(restarted[1], restarted[2]);
        for _ in 0..2 {
            let truncated: [i64; 3] = writer
                .query_row("PRAGMA main.wal_checkpoint(TRUNCATE);", [], |row| {
                    Ok([row.get(0)?, row.get(1)?, row.get(2)?])
                })
                .unwrap();
            assert_eq!(truncated, [0, 0, 0]);
        }
    }

    #[test]
    fn native_truncate_status_reports_empty_wal_for_direct_and_prepared_queries() {
        asupersync::test_utils::run_test(|| async {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("native-checkpoint.db");
            let conn = Connection::open(path.to_str().unwrap()).await.unwrap();
            conn.execute("PRAGMA journal_mode=WAL;").await.unwrap();
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY);")
                .await
                .unwrap();
            for prepared in [false, true] {
                conn.execute("BEGIN;").await.unwrap();
                conn.execute("INSERT INTO t DEFAULT VALUES;").await.unwrap();
                conn.execute("COMMIT;").await.unwrap();
                let cx = conn.op_cx().unwrap();
                assert!(conn.pager.wal_frame_count(&cx).await > 0);
                let sql = "PRAGMA main.wal_checkpoint(TRUNCATE);";
                let rows = if prepared {
                    conn.prepare(sql).await.unwrap().query().await.unwrap()
                } else {
                    conn.query(sql).await.unwrap()
                };
                assert_eq!(rows.len(), 1);
                assert_eq!(
                    rows[0].values(),
                    &[
                        SqliteValue::Integer(0),
                        SqliteValue::Integer(0),
                        SqliteValue::Integer(0),
                    ]
                );
                assert_eq!(conn.pager.wal_frame_count(&cx).await, 0);
            }
            conn.close().await.unwrap();
        });
    }
}

#[cfg(test)]
mod integrity_regressions;
