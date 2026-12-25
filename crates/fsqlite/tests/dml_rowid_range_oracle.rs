//! bd-delete-rowid-range / bd-update-rowid-range: `DELETE|UPDATE ... WHERE <rowid> <range>` scans the
//! [lower, upper] slice alone (SeekGE/SeekGT to the lower bound or Rewind without one, stop past the
//! upper) instead of the whole table, whether the bounds are literals, parameters or constant
//! expressions and whether or not the WHERE has other terms. The resulting table state is compared
//! byte-exact against C SQLite, and the program is checked for the seek and the stop.
use fsqlite::Connection;
use fsqlite_types::SqliteValue;
fn render(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        ),
    }
}
async fn frank_state(c: &Connection) -> Vec<Vec<String>> {
    let mut r: Vec<Vec<String>> = c
        .query("SELECT id, a, c, x FROM t")
        .await
        .unwrap()
        .iter()
        .map(|row| row.values().iter().map(render).collect())
        .collect();
    r.sort();
    r
}
fn sqlite_state(c: &rusqlite::Connection) -> Vec<Vec<String>> {
    let mut stmt = c.prepare("SELECT id, a, c, x FROM t").unwrap();
    let mut r: Vec<Vec<String>> = stmt
        .query_map([], |row| {
            Ok((0..4)
                .map(|i| match row.get_unwrap::<_, rusqlite::types::Value>(i) {
                    rusqlite::types::Value::Null => "NULL".to_owned(),
                    rusqlite::types::Value::Integer(x) => x.to_string(),
                    rusqlite::types::Value::Real(f) => format!("{f:?}"),
                    rusqlite::types::Value::Text(s) => format!("'{s}'"),
                    rusqlite::types::Value::Blob(b) => format!(
                        "X'{}'",
                        b.iter().map(|x| format!("{x:02X}")).collect::<String>()
                    ),
                })
                .collect::<Vec<_>>())
        })
        .unwrap()
        .map(Result::unwrap)
        .collect();
    r.sort();
    r
}

/// How the program reaches its rows.
#[derive(Clone, Copy)]
struct RangePlan {
    /// The opcode that positions the scan.
    start: &'static str,
    /// The comparison that ends the scan past the upper bound.
    stop: Option<&'static str>,
    /// Whether each row is changed where the scan stands (bd-w4pr1.13.20), or
    /// its rowid is collected first and sought again.
    one_pass: bool,
}

const fn one_pass(start: &'static str, stop: Option<&'static str>) -> RangePlan {
    RangePlan {
        start,
        stop,
        one_pass: true,
    }
}

const fn two_passes(start: &'static str, stop: Option<&'static str>) -> RangePlan {
    RangePlan {
        start,
        stop,
        one_pass: false,
    }
}

/// A scan that no rowid bound limits.
const WHOLE_TABLE: RangePlan = one_pass("Rewind", None);

async fn assert_range_plan(c: &Connection, sql: &str, plan: RangePlan) {
    let program = c.query(&format!("EXPLAIN {sql}")).await.unwrap();
    let ops: Vec<String> = program
        .iter()
        .map(|row| match row.values().get(1) {
            Some(SqliteValue::Text(opcode)) => opcode.to_string(),
            other => panic!("EXPLAIN opcode column was not text: {other:?}"),
        })
        .collect();
    let positions =
        |opcode: &str| -> Vec<usize> { (0..ops.len()).filter(|&at| ops[at] == opcode).collect() };
    let starts: Vec<&str> = ops
        .iter()
        .map(String::as_str)
        .filter(|op| matches!(*op, "Rewind" | "SeekGE" | "SeekGT"))
        .collect();
    assert_eq!(starts, [plan.start], "one scan in `{sql}`: {ops:?}");

    let next = positions("Next");
    assert_eq!(next.len(), 1, "one scan in `{sql}`: {ops:?}");
    let Some(SqliteValue::Integer(loop_top)) = program[next[0]].values().get(3) else {
        panic!("Next has no jump target: {:?}", program[next[0]]);
    };
    let loop_top = usize::try_from(*loop_top).unwrap();
    let stop = (ops[loop_top] == "Rowid")
        .then(|| ops[loop_top + 1].as_str())
        .filter(|op| matches!(*op, "Gt" | "Ge"));
    assert_eq!(stop, plan.stop, "upper stop first in `{sql}`: {ops:?}");

    if plan.one_pass {
        assert_eq!(
            positions("RowSetAdd").len(),
            0,
            "one pass in `{sql}`: {ops:?}"
        );
        let delete = positions("Delete");
        assert!(
            delete.len() == 1 && loop_top < delete[0] && delete[0] < next[0],
            "`{sql}` must change each row inside the scan: {ops:?}"
        );
    } else {
        assert_eq!(positions("RowSetAdd").len(), 1, "`{sql}`: {ops:?}");
        let read = positions("RowSetRead");
        assert_eq!(read.len(), 1, "`{sql}`: {ops:?}");
        assert_eq!(
            ops[read[0] + 1],
            "SeekRowid",
            "Pass 2 must reseek each collected rowid immediately after RowSetRead: {ops:?}"
        );
    }
}
async fn fresh() -> (Connection, rusqlite::Connection) {
    let f = Connection::open(":memory:").await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    for s in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, c INTEGER, x TEXT);",
        "CREATE INDEX idx_c ON t(c);",
    ] {
        f.execute(s).await.unwrap();
        r.execute_batch(s).unwrap();
    }
    for i in 1..=300_i64 {
        let s = format!(
            "INSERT INTO t VALUES ({i}, {}, {}, 'v{}');",
            i % 20,
            i % 12,
            i % 7
        );
        f.execute(&s).await.unwrap();
        r.execute_batch(&s).unwrap();
    }
    (f, r)
}

async fn assert_integrity(f: &Connection, r: &rusqlite::Connection) {
    let frank = f.query("PRAGMA integrity_check").await.unwrap();
    assert!(matches!(
        frank.first().and_then(|row| row.values().first()),
        Some(SqliteValue::Text(result)) if result.to_string() == "ok"
    ));
    let sqlite: String = r
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    assert_eq!(sqlite, "ok");
}

fn to_rusqlite(value: &SqliteValue) -> rusqlite::types::Value {
    match value {
        SqliteValue::Null => rusqlite::types::Value::Null,
        SqliteValue::Integer(n) => rusqlite::types::Value::Integer(*n),
        SqliteValue::Float(f) => rusqlite::types::Value::Real(*f),
        SqliteValue::Text(s) => rusqlite::types::Value::Text(s.to_string()),
        SqliteValue::Blob(b) => rusqlite::types::Value::Blob(b.to_vec()),
    }
}

async fn check(dml: &str, plan: RangePlan) {
    let (f, r) = fresh().await;
    assert_range_plan(&f, dml, plan).await;
    check_params(&f, &r, dml, &[]).await;
}

/// Run `dml` with `params` on both databases: the same count of changed rows
/// and the same table.
async fn check_params(f: &Connection, r: &rusqlite::Connection, dml: &str, params: &[SqliteValue]) {
    let changed = f
        .execute_with_params(dml, params)
        .await
        .unwrap_or_else(|error| panic!("`{dml}` {params:?}: {error}"));
    let expected = r
        .execute(
            dml,
            rusqlite::params_from_iter(params.iter().map(to_rusqlite)),
        )
        .unwrap();
    assert_eq!(changed, expected, "rows changed by `{dml}` {params:?}");
    assert_eq!(
        frank_state(f).await,
        sqlite_state(r),
        "state diverged after `{dml}` {params:?}"
    );
    assert_integrity(f, r).await;
}

async fn frank_returning(c: &Connection, sql: &str) -> Vec<Vec<String>> {
    let mut rows: Vec<Vec<String>> = c
        .query(sql)
        .await
        .unwrap()
        .iter()
        .map(|row| row.values().iter().map(render).collect())
        .collect();
    rows.sort();
    rows
}

fn sqlite_returning(c: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut stmt = c.prepare(sql).unwrap();
    let width = stmt.column_count();
    let mut rows: Vec<Vec<String>> = stmt
        .query_map([], |row| {
            Ok((0..width)
                .map(|i| match row.get_unwrap::<_, rusqlite::types::Value>(i) {
                    rusqlite::types::Value::Null => "NULL".to_owned(),
                    rusqlite::types::Value::Integer(x) => x.to_string(),
                    rusqlite::types::Value::Real(f) => format!("{f:?}"),
                    rusqlite::types::Value::Text(s) => format!("'{s}'"),
                    rusqlite::types::Value::Blob(b) => format!(
                        "X'{}'",
                        b.iter().map(|x| format!("{x:02X}")).collect::<String>()
                    ),
                })
                .collect::<Vec<_>>())
        })
        .unwrap()
        .map(Result::unwrap)
        .collect();
    rows.sort();
    rows
}
#[test]
fn dml_rowid_range_matches_sqlite() {
    asupersync::test_utils::run_test(|| async {
        for (dml, plan) in [
            // Both ends, one end, and none.
            (
                "DELETE FROM t WHERE id BETWEEN 50 AND 100",
                one_pass("SeekGE", Some("Gt")),
            ),
            (
                "DELETE FROM t WHERE id >= 100 AND id <= 150",
                one_pass("SeekGE", Some("Gt")),
            ),
            (
                "DELETE FROM t WHERE id > 100 AND id < 110",
                one_pass("SeekGT", Some("Ge")),
            ),
            ("DELETE FROM t WHERE id > 250", one_pass("SeekGT", None)),
            ("DELETE FROM t WHERE id >= 298", one_pass("SeekGE", None)),
            (
                "DELETE FROM t WHERE id < 20",
                one_pass("Rewind", Some("Ge")),
            ),
            (
                "DELETE FROM t WHERE id <= 3",
                one_pass("Rewind", Some("Gt")),
            ),
            ("DELETE FROM t WHERE id <> 3", WHOLE_TABLE),
            // Empty: past the last row, and bounds that contradict each other.
            (
                "DELETE FROM t WHERE id BETWEEN 999 AND 1099",
                one_pass("SeekGE", Some("Gt")),
            ),
            (
                "DELETE FROM t WHERE id >= 200 AND id < 100",
                one_pass("SeekGE", Some("Ge")),
            ),
            ("DELETE FROM t WHERE id < 1", one_pass("Rewind", Some("Ge"))),
            // Reversed operands, and the rowid under an alias.
            (
                "DELETE FROM t AS q WHERE 50 <= q.id AND 60 > q.rowid",
                one_pass("SeekGE", Some("Ge")),
            ),
            // Constant expressions.
            ("DELETE FROM t WHERE id > -2", one_pass("SeekGT", None)),
            (
                "DELETE FROM t WHERE id < 5 * 4",
                one_pass("Rewind", Some("Ge")),
            ),
            (
                "DELETE FROM t WHERE id BETWEEN 5 * 4 AND abs(-30)",
                one_pass("SeekGE", Some("Gt")),
            ),
            // Other terms, tested on the rows within the range alone.
            (
                "DELETE FROM t WHERE id BETWEEN 50 AND 100 AND a = 5",
                one_pass("SeekGE", Some("Gt")),
            ),
            (
                "DELETE FROM t WHERE x <> 'v3' AND id < 40 AND a > 5",
                one_pass("Rewind", Some("Ge")),
            ),
            (
                "DELETE FROM t WHERE id > 20 AND id > 280 AND a < 15",
                one_pass("SeekGT", None),
            ),
            // No rowid bound: a range of another column, and an OR.
            ("DELETE FROM t WHERE a BETWEEN 5 AND 10", WHOLE_TABLE),
            ("DELETE FROM t WHERE id > 290 OR a = 5", WHOLE_TABLE),
            // UPDATE takes the same scans.
            (
                "UPDATE t SET x = 'r' WHERE id BETWEEN 50 AND 100",
                one_pass("SeekGE", Some("Gt")),
            ),
            (
                "UPDATE t SET a = a + 1 WHERE id > 250",
                one_pass("SeekGT", None),
            ),
            (
                "UPDATE t SET c = c * 2 WHERE id >= 100 AND id <= 150",
                one_pass("SeekGE", Some("Gt")),
            ),
            (
                "UPDATE t SET x = 'u' WHERE id < 20",
                one_pass("Rewind", Some("Ge")),
            ),
            (
                "UPDATE t SET x = 'c' WHERE id BETWEEN 50 AND 100 AND a = 5",
                one_pass("SeekGE", Some("Gt")),
            ),
            (
                "UPDATE t SET x = 'neg' WHERE id > -2",
                one_pass("SeekGT", None),
            ),
            (
                "UPDATE t SET x = 'e' WHERE id BETWEEN 999 AND 1099",
                one_pass("SeekGE", Some("Gt")),
            ),
            // Moving a row past the scan needs the rowids first, and so does
            // a subquery that reads the table being changed.
            (
                "UPDATE t SET id = id + 10000 WHERE id BETWEEN 60 AND 62",
                two_passes("SeekGE", Some("Gt")),
            ),
            (
                "UPDATE t SET id = id + 10000 WHERE id > 290",
                two_passes("SeekGT", None),
            ),
            (
                "UPDATE t SET id = -id WHERE id <= 5",
                two_passes("Rewind", Some("Gt")),
            ),
        ] {
            check(dml, plan).await;
        }

        // DELETE RETURNING reads the old row image in Pass 2; the bounded collector must not alter either
        // the returned set or the final table/index state.
        let (f, r) = fresh().await;
        let returning = "DELETE FROM t WHERE id BETWEEN 40 AND 44 RETURNING id, c, x";
        assert_range_plan(&f, returning, two_passes("SeekGE", Some("Gt"))).await;
        assert_eq!(
            frank_returning(&f, returning).await,
            sqlite_returning(&r, returning)
        );
        assert_eq!(frank_state(&f).await, sqlite_state(&r));
        assert_integrity(&f, &r).await;
    });
}

/// A bound known only when the statement runs is compared by its own storage
/// class: a REAL between two rowids, numeric text (converted), and text or a
/// BLOB (above every rowid). A NULL admits no row.
#[test]
fn dml_rowid_range_with_parameters_matches_sqlite() {
    asupersync::test_utils::run_test(|| async {
        let text = |s: &str| SqliteValue::Text(s.into());
        let bounds = [
            SqliteValue::Integer(280),
            SqliteValue::Integer(-1),
            SqliteValue::Integer(i64::MAX),
            SqliteValue::Integer(i64::MIN),
            SqliteValue::Float(280.0),
            SqliteValue::Float(279.5),
            SqliteValue::Float(-0.5),
            SqliteValue::Float(1e300),
            SqliteValue::Float(-1e300),
            text("280"),
            text("279.5"),
            text("abc"),
            text(""),
            SqliteValue::Blob(vec![0x32].into()),
            SqliteValue::Null,
        ];
        for (dml, plan) in [
            ("DELETE FROM t WHERE id > ?1", one_pass("SeekGT", None)),
            ("DELETE FROM t WHERE id >= ?1", one_pass("SeekGE", None)),
            (
                "DELETE FROM t WHERE id < ?1",
                one_pass("Rewind", Some("Ge")),
            ),
            (
                "DELETE FROM t WHERE id <= ?1",
                one_pass("Rewind", Some("Gt")),
            ),
            (
                "DELETE FROM t WHERE id > ?1 AND a = 5",
                one_pass("SeekGT", None),
            ),
            (
                "UPDATE t SET x = x || ?1 WHERE id <= ?1 AND a > 5",
                one_pass("Rewind", Some("Gt")),
            ),
            (
                "UPDATE t SET id = id + 10000 WHERE id >= ?1",
                two_passes("SeekGE", None),
            ),
        ] {
            for bound in &bounds {
                let (f, r) = fresh().await;
                assert_range_plan(&f, dml, plan).await;
                check_params(&f, &r, dml, std::slice::from_ref(bound)).await;
            }
        }
        // Every parameter keeps its own slot, whichever part of the statement
        // the program evaluates first.
        for (dml, plan, params) in [
            (
                "UPDATE t SET x = ? WHERE id >= ? AND id < ?",
                one_pass("SeekGE", Some("Ge")),
                vec![
                    text("bound"),
                    SqliteValue::Integer(10),
                    SqliteValue::Integer(14),
                ],
            ),
            (
                "UPDATE t SET x = ?, a = ? WHERE a > ? AND id >= ? AND x <> ? AND id < ?",
                one_pass("SeekGE", Some("Ge")),
                vec![
                    text("many"),
                    SqliteValue::Integer(77),
                    SqliteValue::Integer(4),
                    SqliteValue::Integer(100),
                    text("v3"),
                    SqliteValue::Integer(140),
                ],
            ),
            (
                "DELETE FROM t WHERE a < ? AND id BETWEEN ? AND ? AND x = ?",
                one_pass("SeekGE", Some("Gt")),
                vec![
                    SqliteValue::Integer(12),
                    SqliteValue::Integer(50),
                    SqliteValue::Integer(200),
                    text("v4"),
                ],
            ),
        ] {
            let (f, r) = fresh().await;
            assert_range_plan(&f, dml, plan).await;
            check_params(&f, &r, dml, &params).await;
        }
    });
}
