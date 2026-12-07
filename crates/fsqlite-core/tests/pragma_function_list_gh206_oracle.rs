#![recursion_limit = "512"]

//! GH #206 (bd-gh-pragma-introspection-29g0a): `PRAGMA function_list` returned
//! an empty result — function introspection reported no registered SQL
//! functions. It must return a non-empty catalog of the built-in functions.
//!
//! bd-8baag: the catalog listed only fsqlite-func's core, so feature detection
//! such as `SELECT 1 FROM pragma_function_list WHERE name = 'json_extract'`
//! failed although the function works. It now lists what the connection
//! resolves, row for row as stock SQLite does, checked against rusqlite (the
//! bundled SQLite 3.54.1) below.
//!
//! The catalog rows are `name|builtin|type|enc|narg|flags`.

use fsqlite_core::connection::Connection;
use fsqlite_error::Result;
use fsqlite_func::ScalarFunction;
use fsqlite_types::value::SqliteValue;
use std::collections::{BTreeMap, BTreeSet};

fn as_text(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Text(s) => s.to_string(),
        other => panic!("expected TEXT, got {other:?}"),
    }
}

fn as_int(v: &SqliteValue) -> i64 {
    match v {
        SqliteValue::Integer(n) => *n,
        other => panic!("expected INTEGER, got {other:?}"),
    }
}

/// (name, builtin, type, enc, narg) tuples from frank's `PRAGMA function_list`.
async fn frank_function_list(conn: &Connection) -> Vec<(String, i64, String, String, i64)> {
    conn.query("PRAGMA function_list")
        .await
        .expect("PRAGMA function_list must succeed")
        .iter()
        .map(|row| {
            let v = row.values();
            assert_eq!(v.len(), 6, "function_list row must have 6 columns");
            (
                as_text(&v[0]),
                as_int(&v[1]),
                as_text(&v[2]),
                as_text(&v[3]),
                as_int(&v[4]),
            )
        })
        .collect()
}

fn sqlite_function_names() -> BTreeSet<String> {
    let r = rusqlite::Connection::open_in_memory().unwrap();
    let mut stmt = r.prepare("SELECT name FROM pragma_function_list").unwrap();
    let names = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .map(Result::unwrap)
        .map(|n| n.to_ascii_lowercase())
        .collect();
    names
}

/// The catalog is non-empty and contains standard scalar functions classified
/// as scalar (`type = 's'`), `builtin = 1`, `enc = 'utf8'`.
#[test]
fn function_list_is_nonempty_with_scalars_gh206() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        let rows = frank_function_list(&conn).await;
        assert!(
            !rows.is_empty(),
            "PRAGMA function_list must return a non-empty catalog"
        );

        for scalar in ["abs", "length", "upper", "lower", "typeof", "coalesce"] {
            let row = rows
                .iter()
                .find(|(name, ..)| name.eq_ignore_ascii_case(scalar))
                .unwrap_or_else(|| panic!("scalar `{scalar}` missing from function_list"));
            assert_eq!(row.1, 1, "`{scalar}` builtin flag must be 1");
            assert_eq!(row.2, "s", "`{scalar}` type must be scalar 's'");
            assert_eq!(row.3, "utf8", "`{scalar}` enc must be 'utf8'");
        }

        // `abs(x)` has arity 1; `coalesce(X,Y,...)` takes two or more, which
        // SQLite encodes as narg = -4.
        let abs = rows.iter().find(|(n, ..)| n == "abs").unwrap();
        assert_eq!(abs.4, 1, "abs narg must be 1");
        let coalesce = rows.iter().find(|(n, ..)| n == "coalesce").unwrap();
        assert_eq!(coalesce.4, -4, "coalesce narg must be -4 (two or more)");
    });
}

/// Aggregate functions are present in the catalog (as builtins), even though
/// their `type` classification is not asserted.
#[test]
fn function_list_contains_aggregates_gh206() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        let rows = frank_function_list(&conn).await;
        for agg in ["count", "sum", "min", "max", "group_concat"] {
            let row = rows
                .iter()
                .find(|(name, ..)| name.eq_ignore_ascii_case(agg))
                .unwrap_or_else(|| panic!("aggregate `{agg}` missing from function_list"));
            assert_eq!(row.1, 1, "`{agg}` builtin flag must be 1");
        }
    });
}

/// Oracle tie: every function in a core, portable set that stock SQLite reports
/// must also appear in frank's catalog.
#[test]
fn function_list_covers_core_sqlite_functions_gh206() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        let frank: BTreeSet<String> = frank_function_list(&conn)
            .await
            .into_iter()
            .map(|(name, ..)| name.to_ascii_lowercase())
            .collect();
        let sqlite = sqlite_function_names();

        let core = [
            "abs",
            "coalesce",
            "hex",
            "ifnull",
            "instr",
            "length",
            "lower",
            "ltrim",
            "max",
            "min",
            "nullif",
            "quote",
            "replace",
            "round",
            "rtrim",
            "substr",
            "trim",
            "typeof",
            "upper",
            "count",
            "sum",
            "total",
            "avg",
            "group_concat",
        ];
        for f in core {
            assert!(
                sqlite.contains(f),
                "oracle drift: stock SQLite lacks `{f}` (test premise wrong)"
            );
            assert!(
                frank.contains(f),
                "frank function_list is missing core function `{f}`"
            );
        }
    });
}

/// One catalog row: `(name, builtin, type, enc, narg, flags)`.
type CatalogRow = (String, i64, String, String, i64, i64);

/// `(type, enc, narg)` of a row.
type RowShape = (String, String, i64);

/// SQLite's `SQLITE_SUBTYPE` and `SQLITE_DIRECTONLY` function flags. fsqlite
/// models neither, so the `flags` of a stock row carrying one are not compared.
const SQLITE_SUBTYPE: i64 = 0x10_0000;
const SQLITE_DIRECTONLY: i64 = 0x8_0000;

/// `flags` of a deterministic and of a non-deterministic function:
/// `SQLITE_DETERMINISTIC` (0x800) or nothing, XOR `SQLITE_INNOCUOUS`.
const FLAGS_DETERMINISTIC: i64 = 0x20_0800;
const FLAGS_NONDETERMINISTIC: i64 = 0x20_0000;

/// Stock built-ins fsqlite does not register. Stock evaluates the
/// `CURRENT_DATE` / `CURRENT_TIME` / `CURRENT_TIMESTAMP` keywords through functions
/// of those names that SQL cannot call (`current_date()` is a syntax error);
/// fsqlite loads no extensions and has no `sqlite_log`.
const STOCK_ONLY: [&str; 5] = [
    "current_date",
    "current_time",
    "current_timestamp",
    "load_extension",
    "sqlite_log",
];

/// The math functions, which the bundled SQLite compiles out
/// (no `SQLITE_ENABLE_MATH_FUNCTIONS`). `(name, narg)` as the SQLite 3.54.1
/// shell built with them lists them: all scalar, `utf8`, deterministic.
const MATH_ROWS: [(&str, i64); 30] = [
    ("acos", 1),
    ("acosh", 1),
    ("asin", 1),
    ("asinh", 1),
    ("atan", 1),
    ("atan2", 2),
    ("atanh", 1),
    ("ceil", 1),
    ("ceiling", 1),
    ("cos", 1),
    ("cosh", 1),
    ("degrees", 1),
    ("exp", 1),
    ("floor", 1),
    ("ln", 1),
    ("log", 1),
    ("log", 2),
    ("log10", 1),
    ("log2", 1),
    ("mod", 2),
    ("pi", 0),
    ("pow", 2),
    ("power", 2),
    ("radians", 1),
    ("sin", 1),
    ("sinh", 1),
    ("sqrt", 1),
    ("tan", 1),
    ("tanh", 1),
    ("trunc", 1),
];

/// fsqlite's built-in percentile aggregates; SQLite has them only in the
/// optional `percentile` extension, which the bundled build leaves out.
const FSQLITE_ONLY_AGGREGATES: [&str; 4] =
    ["median", "percentile", "percentile_cont", "percentile_disc"];

fn catalog_row(
    name: String,
    builtin: i64,
    kind: String,
    enc: String,
    narg: i64,
    flags: i64,
) -> CatalogRow {
    (name, builtin, kind, enc, narg, flags)
}

/// Every row of frank's `PRAGMA function_list`.
async fn frank_catalog(conn: &Connection) -> Vec<CatalogRow> {
    conn.query("PRAGMA function_list")
        .await
        .expect("PRAGMA function_list must succeed")
        .iter()
        .map(|row| {
            let v = row.values();
            assert_eq!(v.len(), 6, "function_list row must have 6 columns");
            catalog_row(
                as_text(&v[0]),
                as_int(&v[1]),
                as_text(&v[2]),
                as_text(&v[3]),
                as_int(&v[4]),
                as_int(&v[5]),
            )
        })
        .collect()
}

/// Every row of stock SQLite's `pragma_function_list`.
fn stock_catalog() -> Vec<CatalogRow> {
    let r = rusqlite::Connection::open_in_memory().unwrap();
    let mut stmt = r
        .prepare("SELECT name, builtin, type, enc, narg, flags FROM pragma_function_list")
        .unwrap();
    stmt.query_map([], |row| {
        Ok(catalog_row(
            row.get(0)?,
            row.get(1)?,
            row.get(2)?,
            row.get(3)?,
            row.get(4)?,
            row.get(5)?,
        ))
    })
    .unwrap()
    .map(|row| row.unwrap())
    .collect()
}

/// Rows grouped by name, each name mapping its row shapes to their `flags`.
fn shapes_by_name<'a>(
    rows: impl Iterator<Item = &'a CatalogRow>,
) -> BTreeMap<String, BTreeMap<RowShape, i64>> {
    let mut by_name: BTreeMap<String, BTreeMap<RowShape, i64>> = BTreeMap::new();
    for (name, _, kind, enc, narg, flags) in rows {
        let previous = by_name
            .entry(name.clone())
            .or_default()
            .insert((kind.clone(), enc.clone(), *narg), *flags);
        assert!(
            previous.is_none(),
            "`{name}` lists ({kind}, {enc}, {narg}) twice"
        );
    }
    by_name
}

/// bd-8baag: frank lists its built-in functions row for row as SQLite 3.54.1
/// lists its own. Every name stock reports with `builtin = 1` must have the
/// same `(type, enc, narg)` rows in frank, and the same `flags` wherever stock
/// sets no flag fsqlite does not model. Frank lists no built-in stock lacks,
/// save the math functions (checked against the math-enabled shell's rows) and
/// the percentile aggregates. The JSON functions are built-ins, as in SQLite;
/// before bd-8baag frank listed none of them, and `json_valid` and friends were
/// one variadic row where stock has a one- and a two-argument row.
#[test]
fn function_list_matches_stock_builtin_rows_bd_8baag() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        let frank = frank_catalog(&conn).await;
        let stock = stock_catalog();
        let frank_builtin = shapes_by_name(frank.iter().filter(|row| row.1 == 1));
        let stock_builtin = shapes_by_name(stock.iter().filter(|row| row.1 == 1));
        assert!(
            stock_builtin.len() > 100 && stock_builtin.contains_key("json_extract"),
            "oracle drift: stock lists {} built-in names",
            stock_builtin.len()
        );

        for name in STOCK_ONLY {
            assert!(
                stock_builtin.contains_key(name),
                "oracle drift: stock no longer lists built-in `{name}`"
            );
            assert!(
                !frank.iter().any(|row| row.0 == name),
                "frank lists `{name}`, which it does not register"
            );
        }
        for name in MATH_ROWS
            .iter()
            .map(|(name, _)| *name)
            .chain(FSQLITE_ONLY_AGGREGATES)
        {
            assert!(
                !stock_builtin.contains_key(name),
                "oracle drift: the bundled SQLite now lists `{name}`"
            );
        }

        let mut diffs = Vec::new();
        for (name, stock_rows) in &stock_builtin {
            if STOCK_ONLY.contains(&name.as_str()) {
                continue;
            }
            let Some(frank_rows) = frank_builtin.get(name) else {
                diffs.push(format!("{name}: missing from frank; stock {stock_rows:?}"));
                continue;
            };
            let stock_shapes: BTreeSet<&RowShape> = stock_rows.keys().collect();
            let frank_shapes: BTreeSet<&RowShape> = frank_rows.keys().collect();
            if frank_shapes != stock_shapes {
                diffs.push(format!(
                    "{name}: frank rows {frank_shapes:?}, stock rows {stock_shapes:?}"
                ));
                continue;
            }
            for (shape, stock_flags) in stock_rows {
                let frank_flags = frank_rows[shape];
                if stock_flags & (SQLITE_SUBTYPE | SQLITE_DIRECTONLY) == 0
                    && frank_flags != *stock_flags
                {
                    diffs.push(format!(
                        "{name} {shape:?}: frank flags {frank_flags}, stock flags {stock_flags}"
                    ));
                }
            }
        }
        for (name, frank_rows) in &frank_builtin {
            if stock_builtin.contains_key(name) || FSQLITE_ONLY_AGGREGATES.contains(&name.as_str())
            {
                continue;
            }
            let math_rows: BTreeMap<RowShape, i64> = MATH_ROWS
                .iter()
                .filter(|(math_name, _)| *math_name == name.as_str())
                .map(|(_, narg)| {
                    (
                        ("s".to_owned(), "utf8".to_owned(), *narg),
                        FLAGS_DETERMINISTIC,
                    )
                })
                .collect();
            if math_rows.is_empty() {
                diffs.push(format!(
                    "{name}: frank lists a built-in SQLite does not have: {frank_rows:?}"
                ));
            } else if *frank_rows != math_rows {
                diffs.push(format!(
                    "{name}: frank rows {frank_rows:?}, math-enabled SQLite rows {math_rows:?}"
                ));
            }
        }
        assert!(
            diffs.is_empty(),
            "{} names differ from SQLite's pragma_function_list:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

struct Bd8baagDeterministic;

impl ScalarFunction for Bd8baagDeterministic {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        Ok(args[0].clone())
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &str {
        "Bd8baag_Deterministic"
    }
}

struct Bd8baagVolatile;

impl ScalarFunction for Bd8baagVolatile {
    fn invoke(&self, _args: &[SqliteValue]) -> Result<SqliteValue> {
        Ok(SqliteValue::Integer(1))
    }

    fn num_args(&self) -> i32 {
        0
    }

    fn name(&self) -> &str {
        "bd8baag_volatile"
    }
}

fn rows_named(rows: &[CatalogRow], name: &str) -> Vec<CatalogRow> {
    rows.iter().filter(|row| row.0 == name).cloned().collect()
}

/// A connection's rows for `name` without `flags`.
fn rows_named_without_flags(
    rows: &[CatalogRow],
    name: &str,
) -> Vec<(String, i64, String, String, i64)> {
    rows_named(rows, name)
        .into_iter()
        .map(|(name, builtin, kind, enc, narg, _)| (name, builtin, kind, enc, narg))
        .collect()
}

/// bd-8baag: what a connection resolves is what it lists. Extension functions
/// are listed with `builtin = 0`, as SQLite lists them. Application functions
/// appear once registered, on that connection only, under their lowercased
/// name, with `builtin = 0` and their determinism in `flags` (SQLite lowercases
/// a created function's name and reports `SQLITE_DETERMINISTIC` the same way).
/// Feature detection through the table-valued form finds a JSON function. The
/// FTS5 auxiliary functions (`bm25`, `highlight`, `snippet`) are not compared:
/// SQLite registers them as `narg = -1` placeholders, fsqlite at the arity a
/// MATCH query calls them with.
#[test]
fn function_list_reports_what_the_connection_resolves_bd_8baag() {
    asupersync::test_utils::run_test(|| async {
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        let stock_list = stock_catalog();
        let conn = Connection::open(":memory:").await.unwrap();
        let before = frank_catalog(&conn).await;

        for name in ["fts5_source_id", "fts5_insttoken", "fts5_locale"] {
            let stock_rows = rows_named_without_flags(&stock_list, name);
            assert!(
                !stock_rows.is_empty() && stock_rows.iter().all(|row| row.1 == 0),
                "oracle drift: stock lists {name} as {stock_rows:?}"
            );
            assert_eq!(
                rows_named_without_flags(&before, name),
                stock_rows,
                "frank must list extension function {name} as SQLite does"
            );
        }

        let detect = "SELECT count(*) FROM pragma_function_list WHERE name = 'json_extract'";
        let stock_found: i64 = stock.query_row(detect, [], |row| row.get(0)).unwrap();
        let frank_found = conn.query(detect).await.expect("feature detection");
        assert_eq!(stock_found, 1, "oracle drift: stock json_extract rows");
        assert_eq!(
            frank_found[0].values(),
            [SqliteValue::Integer(stock_found)].as_slice(),
            "feature detection must find json_extract as it does in SQLite"
        );

        for name in ["bd8baag_deterministic", "bd8baag_volatile"] {
            assert!(
                rows_named(&before, name).is_empty(),
                "{name} is listed before it is registered"
            );
        }
        conn.register_deterministic_scalar_function(Bd8baagDeterministic);
        conn.register_nondeterministic_scalar_function(Bd8baagVolatile);
        let after = frank_catalog(&conn).await;
        assert_eq!(
            rows_named(&after, "bd8baag_deterministic"),
            vec![catalog_row(
                "bd8baag_deterministic".to_owned(),
                0,
                "s".to_owned(),
                "utf8".to_owned(),
                2,
                FLAGS_DETERMINISTIC,
            )]
        );
        assert_eq!(
            rows_named(&after, "bd8baag_volatile"),
            vec![catalog_row(
                "bd8baag_volatile".to_owned(),
                0,
                "s".to_owned(),
                "utf8".to_owned(),
                0,
                FLAGS_NONDETERMINISTIC,
            )]
        );
        assert!(
            rows_named(&after, "Bd8baag_Deterministic").is_empty(),
            "listed names are lowercased"
        );
        let other = Connection::open(":memory:").await.unwrap();
        assert!(
            rows_named(&frank_catalog(&other).await, "bd8baag_deterministic").is_empty(),
            "a function registered on one connection must not be listed on another"
        );
    });
}

/// bd-8baag: the `json_arrow` / `json_double_arrow` names, which only stood
/// behind the `->` and `->>` operators, are no SQL functions, as in SQLite; and
/// a JSON function called with an argument count it does not take is refused
/// with SQLite's message (`json_valid` and friends were unbounded variadics).
#[test]
fn json_names_and_arities_refuse_like_sqlite_bd_8baag() {
    asupersync::test_utils::run_test(|| async {
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        let conn = Connection::open(":memory:").await.unwrap();
        for (sql, message) in [
            (
                r#"SELECT json_arrow('{"a":1}', '$.a')"#,
                "no such function: json_arrow",
            ),
            (
                r#"SELECT json_double_arrow('{"a":1}', '$.a')"#,
                "no such function: json_double_arrow",
            ),
            (
                "SELECT json_array_length()",
                "wrong number of arguments to function json_array_length()",
            ),
            (
                "SELECT json_valid('[]', 1, 2)",
                "wrong number of arguments to function json_valid()",
            ),
        ] {
            let stock_error = stock
                .prepare(sql)
                .err()
                .unwrap_or_else(|| panic!("oracle drift: stock prepares {sql}"))
                .to_string();
            assert!(
                stock_error.contains(message),
                "oracle drift: stock says {stock_error} for {sql}"
            );
            let frank_error = conn
                .query(sql)
                .await
                .err()
                .unwrap_or_else(|| panic!("frank must refuse {sql} as SQLite does"))
                .to_string();
            assert!(
                frank_error.contains(message),
                "frank says {frank_error} for {sql}; SQLite says {message}"
            );
        }
    });
}
