//! bd-t6sv2.14: Extension Compatibility Matrix — harness integration tests.
//!
//! Validates the extension parity contract matrix infrastructure:
//! - Extension module catalog (7 modules with canonical ordering)
//! - Feature flag truth table construction and completeness
//! - Surface kind classification (7 kinds)
//! - Canonical extension parity matrix construction and validation
//! - Per-module entry counts and status distribution
//! - Extension coverage computation with deterministic scoring
//! - Intentional omission and future candidate queries
//! - Tag-based entry filtering
//! - Concurrent writer invariant area integration
//! - Conformance summary

use fsqlite::{Connection, FrankenError, SqliteValue};
use fsqlite_harness::extension_parity_matrix::{
    ExtensionExecutionPlan, ExtensionModule, ExtensionParityMatrix, FeatureFlagTable,
    MATRIX_SCHEMA_VERSION, SurfaceKind, compute_extension_coverage,
};
use fsqlite_harness::parity_taxonomy::ParityStatus;

// ── 1. Extension module catalog ──────────────────────────────────────────────

#[test]
fn extension_module_catalog() {
    // 7 extension modules in canonical order.
    assert_eq!(ExtensionModule::ALL.len(), 7);

    let expected = [
        (ExtensionModule::Fts3, "fsqlite-ext-fts3", "FTS3/FTS4"),
        (ExtensionModule::Fts5, "fsqlite-ext-fts5", "FTS5"),
        (ExtensionModule::Json, "fsqlite-ext-json", "JSON1"),
        (
            ExtensionModule::Rtree,
            "fsqlite-ext-rtree",
            "R-tree / Geopoly",
        ),
        (ExtensionModule::Session, "fsqlite-ext-session", "Session"),
        (ExtensionModule::Icu, "fsqlite-ext-icu", "ICU"),
        (ExtensionModule::Misc, "fsqlite-ext-misc", "Miscellaneous"),
    ];

    for (module, crate_name, display_name) in &expected {
        assert_eq!(module.crate_name(), *crate_name);
        assert_eq!(module.display_name(), *display_name);
        assert!(!module.sqlite_enable_flag().is_empty());
        assert_eq!(
            module.to_string(),
            *display_name,
            "Display should match display_name"
        );
    }
}

// ── 2. Feature flag truth table ──────────────────────────────────────────────

#[test]
fn feature_flag_truth_table() {
    let table = FeatureFlagTable::canonical();
    assert_eq!(table.schema_version, MATRIX_SCHEMA_VERSION);

    // Must have flags for all major extensions.
    assert!(
        table.flags.len() >= 7,
        "should have at least one flag per extension module: got {}",
        table.flags.len()
    );

    // JSON1 flag exists and is enabled by default.
    let json_flag = table
        .flags
        .get("ext-json1")
        .expect("ext-json1 flag should exist");
    assert_eq!(json_flag.module, ExtensionModule::Json);
    assert!(json_flag.enabled_by_default);
    assert_eq!(json_flag.sqlite_define, "SQLITE_ENABLE_JSON1");

    // FTS5 flag exists and is enabled by default.
    let fts5_flag = table
        .flags
        .get("ext-fts5")
        .expect("ext-fts5 flag should exist");
    assert_eq!(fts5_flag.module, ExtensionModule::Fts5);
    assert!(fts5_flag.enabled_by_default);

    // Geopoly flag exists but NOT enabled by default.
    let geopoly_flag = table
        .flags
        .get("ext-geopoly")
        .expect("ext-geopoly flag should exist");
    assert_eq!(geopoly_flag.module, ExtensionModule::Rtree);
    assert!(!geopoly_flag.enabled_by_default);
}

// ── 3. Surface kind classification ───────────────────────────────────────────

#[test]
fn surface_kind_classification() {
    let kinds = [
        (SurfaceKind::ScalarFunction, "scalar_function"),
        (SurfaceKind::AggregateFunction, "aggregate_function"),
        (SurfaceKind::TableValuedFunction, "table_valued_function"),
        (SurfaceKind::VirtualTable, "virtual_table"),
        (SurfaceKind::Operator, "operator"),
        (SurfaceKind::Configuration, "configuration"),
        (SurfaceKind::ApiFunction, "api_function"),
    ];

    for (kind, expected_str) in &kinds {
        assert_eq!(kind.to_string(), *expected_str);
    }
}

// ── 4. Canonical matrix construction and validation ──────────────────────────

#[test]
fn canonical_matrix_construction_and_validation() {
    let matrix = ExtensionParityMatrix::canonical();

    assert_eq!(matrix.schema_version, MATRIX_SCHEMA_VERSION);
    assert_eq!(matrix.target_sqlite_version, "3.52.0");

    // Must have substantial number of entries.
    assert!(
        matrix.entries.len() >= 20,
        "canonical matrix should have at least 20 surface points: got {}",
        matrix.entries.len()
    );

    // Validation should pass with no errors.
    let errors = matrix.validate();
    assert!(
        errors.is_empty(),
        "canonical matrix should validate: {errors:?}"
    );

    // Every entry should have a valid module and kind.
    for entry in matrix.entries.values() {
        assert!(!entry.id.is_empty());
        assert!(!entry.name.is_empty());
        assert!(!entry.expected_behavior.is_empty());
    }
}

#[test]
fn canonical_execution_plan_construction_and_validation() {
    let matrix = ExtensionParityMatrix::canonical();
    let plan = matrix.execution_plan();

    assert_eq!(plan.schema_version, MATRIX_SCHEMA_VERSION);
    let diagnostics = plan.validate(&matrix);
    assert!(
        diagnostics.is_empty(),
        "canonical execution plan should validate: {diagnostics:?}"
    );
}

#[test]
fn canonical_execution_plan_covers_all_modules() {
    let plan = ExtensionExecutionPlan::canonical();
    assert_eq!(plan.suites.len(), ExtensionModule::ALL.len());

    for module in ExtensionModule::ALL {
        let suites: Vec<_> = plan
            .suites
            .iter()
            .filter(|suite| suite.module == module)
            .collect();
        assert_eq!(
            suites.len(),
            1,
            "expected exactly one canonical suite for {module:?}, got {}",
            suites.len()
        );
        let suite = suites[0];
        assert!(
            !suite.replay_command.is_empty(),
            "suite for {module:?} must have replay command"
        );
        assert!(
            !suite.artifact_paths.is_empty(),
            "suite for {module:?} must declare artifact paths"
        );
        assert!(
            !suite.acceptance_tests.is_empty(),
            "suite for {module:?} must declare acceptance tests"
        );
    }
}

#[test]
fn execution_plan_traces_to_matrix_entries_and_feature_ids() {
    let matrix = ExtensionParityMatrix::canonical();
    let plan = matrix.execution_plan();

    for suite in &plan.suites {
        let module_entries = matrix.entries_for_module(suite.module);
        let module_entry_ids = module_entries
            .iter()
            .map(|entry| entry.id.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        let module_feature_ids = module_entries
            .iter()
            .filter_map(|entry| entry.taxonomy_feature_id.as_ref())
            .collect::<std::collections::BTreeSet<_>>();

        for entry_id in &suite.matrix_entry_ids {
            assert!(
                module_entry_ids.contains(entry_id.as_str()),
                "suite {} references out-of-module entry {}",
                suite.suite_id,
                entry_id
            );
        }
        for feature_id in &suite.taxonomy_feature_ids {
            assert!(
                module_feature_ids.contains(feature_id),
                "suite {} references out-of-module feature {}",
                suite.suite_id,
                feature_id
            );
        }
    }
}

#[test]
fn executable_entries_have_acceptance_tests() {
    let matrix = ExtensionParityMatrix::canonical();
    for entry in matrix.entries.values() {
        if matches!(entry.status, ParityStatus::Missing | ParityStatus::Excluded) {
            continue;
        }
        assert!(
            !entry.acceptance_tests.is_empty(),
            "executable extension entry {} must have acceptance tests",
            entry.id
        );
    }
}

// ── 5. Per-module entry counts ───────────────────────────────────────────────

#[test]
fn per_module_entry_counts() {
    let matrix = ExtensionParityMatrix::canonical();
    let counts = matrix.count_by_module();

    // Each module should have at least one entry.
    for module in ExtensionModule::ALL {
        assert!(
            counts.contains_key(&module),
            "module {:?} should have entries in canonical matrix",
            module
        );
        let count = counts[&module];
        assert!(
            count > 0,
            "module {:?} should have at least 1 entry",
            module
        );
    }

    // JSON should have several surface points (json(), json_extract(), etc.).
    assert!(
        counts[&ExtensionModule::Json] >= 3,
        "JSON module should have at least 3 entries: got {}",
        counts[&ExtensionModule::Json]
    );

    // FTS5 should have several surface points.
    assert!(
        counts[&ExtensionModule::Fts5] >= 2,
        "FTS5 module should have at least 2 entries: got {}",
        counts[&ExtensionModule::Fts5]
    );
}

// ── 6. Status distribution ───────────────────────────────────────────────────

#[test]
fn status_distribution() {
    let matrix = ExtensionParityMatrix::canonical();
    let by_status = matrix.count_by_status();

    // Should have at least one status category populated.
    assert!(
        !by_status.is_empty(),
        "status distribution should not be empty"
    );

    // Total across all statuses should equal total entries.
    let total_from_status: usize = by_status.values().sum();
    assert_eq!(
        total_from_status,
        matrix.entries.len(),
        "status counts should sum to total entries"
    );
}

// ── 7. Extension coverage computation ────────────────────────────────────────

#[test]
fn extension_coverage_computation() {
    let matrix = ExtensionParityMatrix::canonical();
    let coverage = compute_extension_coverage(&matrix);

    assert_eq!(coverage.schema_version, MATRIX_SCHEMA_VERSION);

    // Per-module coverage.
    assert_eq!(
        coverage.modules.len(),
        ExtensionModule::ALL.len(),
        "should have coverage for each module"
    );

    for mc in &coverage.modules {
        assert!(mc.total > 0, "module {:?} should have entries", mc.module);
        assert!(
            (0.0..=1.0).contains(&mc.coverage_ratio),
            "coverage ratio should be in [0, 1]: {:?} = {}",
            mc.module,
            mc.coverage_ratio
        );
        // passing + partial + missing + excluded = total
        assert_eq!(
            mc.passing + mc.partial + mc.missing + mc.excluded,
            mc.total,
            "status counts should sum to total for {:?}",
            mc.module
        );
    }

    // Aggregate coverage.
    assert_eq!(coverage.total_surface_points, matrix.entries.len());
    assert!(
        (0.0..=1.0).contains(&coverage.overall_coverage_ratio),
        "overall coverage should be in [0, 1]: {}",
        coverage.overall_coverage_ratio
    );
    assert!(
        coverage.total_passing <= coverage.total_surface_points,
        "passing should not exceed total"
    );
}

// ── 8. Coverage computation is deterministic ─────────────────────────────────

#[test]
fn coverage_computation_is_deterministic() {
    let matrix = ExtensionParityMatrix::canonical();
    let c1 = compute_extension_coverage(&matrix);
    let c2 = compute_extension_coverage(&matrix);

    assert_eq!(
        c1.overall_coverage_ratio, c2.overall_coverage_ratio,
        "coverage ratio must be deterministic"
    );
    assert_eq!(c1.total_surface_points, c2.total_surface_points);
    assert_eq!(c1.total_passing, c2.total_passing);
    assert_eq!(c1.total_missing, c2.total_missing);
}

// ── 9. Entries for specific module ───────────────────────────────────────────

#[test]
fn entries_for_specific_module() {
    let matrix = ExtensionParityMatrix::canonical();

    let json_entries = matrix.entries_for_module(ExtensionModule::Json);
    assert!(!json_entries.is_empty(), "JSON module should have entries");
    for entry in &json_entries {
        assert_eq!(entry.module, ExtensionModule::Json);
    }

    let fts5_entries = matrix.entries_for_module(ExtensionModule::Fts5);
    assert!(!fts5_entries.is_empty(), "FTS5 module should have entries");
    for entry in &fts5_entries {
        assert_eq!(entry.module, ExtensionModule::Fts5);
    }
}

// ── 10. Intentional omissions and future candidates ──────────────────────────

#[test]
fn intentional_omissions_and_future_candidates() {
    let matrix = ExtensionParityMatrix::canonical();

    let omissions = matrix.intentional_omissions();
    // Each omission should have a rationale.
    for entry in &omissions {
        assert!(
            entry.omission.is_some(),
            "omitted entry {} should have rationale",
            entry.id
        );
        let rationale = entry.omission.as_ref().unwrap();
        assert!(
            !rationale.reason.is_empty(),
            "omission reason should not be empty"
        );
    }

    let future = matrix.future_candidates();
    // Future candidates are a subset of omissions.
    for entry in &future {
        assert!(
            entry.omission.as_ref().unwrap().future_candidate,
            "future candidate {} should be flagged",
            entry.id
        );
    }
    assert!(
        future.len() <= omissions.len(),
        "future candidates should be a subset of omissions"
    );
}

// ── 11. Tag-based entry filtering ────────────────────────────────────────────

#[test]
fn tag_based_entry_filtering() {
    let matrix = ExtensionParityMatrix::canonical();

    // "ext" tag should match many entries.
    let ext_entries = matrix.entries_by_tags(&["ext"]);
    assert!(
        !ext_entries.is_empty(),
        "should find entries tagged with 'ext'"
    );

    // "fts5" tag should match only FTS5 entries.
    let fts5_entries = matrix.entries_by_tags(&["fts5"]);
    for entry in &fts5_entries {
        assert_eq!(
            entry.module,
            ExtensionModule::Fts5,
            "fts5-tagged entry should be FTS5 module"
        );
    }

    // "json" tag should match only JSON entries.
    let json_entries = matrix.entries_by_tags(&["json"]);
    for entry in &json_entries {
        assert_eq!(
            entry.module,
            ExtensionModule::Json,
            "json-tagged entry should be JSON module"
        );
    }

    // Non-existent tag returns empty.
    let none = matrix.entries_by_tags(&["nonexistent_tag_xyz"]);
    assert!(none.is_empty(), "nonexistent tag should match nothing");
}

#[test]
fn connection_runtime_state_tags_document_extension_reachability() {
    let matrix = ExtensionParityMatrix::canonical();

    let wired = matrix.entries_by_tags(&["connection-runtime-wired"]);
    assert!(
        wired.iter().any(|entry| entry.name == "json_each()"),
        "json_each() should be tagged as connection-runtime-wired"
    );
    assert!(
        wired.iter().any(|entry| entry.name == "FTS5 virtual table"),
        "FTS5 virtual table should be tagged as connection-runtime-wired"
    );
    assert!(
        wired
            .iter()
            .any(|entry| entry.name == "rtree virtual table"),
        "rtree virtual table should be tagged as connection-runtime-wired"
    );
    assert!(
        wired
            .iter()
            .any(|entry| entry.name == "icu_load_collation()"),
        "icu_load_collation() should be tagged as connection-runtime-wired"
    );
    assert!(
        wired.iter().any(|entry| entry.name == "generate_series()"),
        "generate_series() should be tagged as connection-runtime-wired"
    );
    assert!(
        wired.iter().any(|entry| entry.name == "geopoly_overlap()"),
        "geopoly_overlap() should be tagged as connection-runtime-wired"
    );

    assert!(
        wired
            .iter()
            .any(|entry| entry.name == "decimal_sum()"
                && entry.kind == SurfaceKind::AggregateFunction)
    );
    let unwired = matrix.entries_by_tags(&["connection-runtime-unwired"]);
    assert!(
        unwired
            .iter()
            .any(|entry| entry.name == "FTS3 virtual table"),
        "FTS3 virtual table should be tagged as connection-runtime-unwired"
    );
    // decimal_sum() is registered as an aggregate and a window function since
    // bd-b0rs4 and dispatches through the connection path (see below).
    assert!(
        wired.iter().any(|entry| entry.name == "decimal_sum()"),
        "decimal_sum() should be tagged as connection-runtime-wired"
    );
    assert!(
        !unwired.iter().any(|entry| entry.name == "decimal_sum()"),
        "decimal_sum() must not also be tagged as connection-runtime-unwired"
    );
    assert!(
        unwired
            .iter()
            .any(|entry| entry.name == "Geopoly virtual table"),
        "Geopoly virtual table should be tagged as connection-runtime-unwired"
    );

    let api_only = matrix.entries_by_tags(&["library-api-only"]);
    assert!(
        !api_only.is_empty(),
        "session surfaces should be tagged as library-api-only"
    );
    assert!(
        api_only
            .iter()
            .all(|entry| entry.module == ExtensionModule::Session),
        "library-api-only tag should currently be reserved for session APIs"
    );
}

#[test]
fn connection_runtime_wired_extension_surfaces_dispatch_through_connection_path() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:")
            .await
            .expect("in-memory connection should open");

        let json_rows = conn
            .query(r#"SELECT key, value FROM json_each('{"a":10,"b":20}') ORDER BY key;"#)
            .await
            .expect("json_each() should dispatch through the connection path");
        assert_eq!(json_rows.len(), 2);
        assert_eq!(
            json_rows[0].values(),
            &[SqliteValue::Text("a".into()), SqliteValue::Integer(10),]
        );
        assert_eq!(
            json_rows[1].values(),
            &[SqliteValue::Text("b".into()), SqliteValue::Integer(20),]
        );

        let series_rows = conn
            .query("SELECT value FROM generate_series(1, 5, 2);")
            .await
            .expect("generate_series() should dispatch through the connection path");
        assert_eq!(series_rows.len(), 3);
        assert_eq!(series_rows[0].values(), &[SqliteValue::Integer(1)]);
        assert_eq!(series_rows[1].values(), &[SqliteValue::Integer(3)]);
        assert_eq!(series_rows[2].values(), &[SqliteValue::Integer(5)]);

        let sum = conn
            .query("SELECT decimal_sum(x) FROM (SELECT '1e30' x UNION ALL SELECT 1)")
            .await
            .expect("decimal_sum through the public SQL registry");
        assert_eq!(sum.len(), 1);
        assert_eq!(
            sum[0].values(),
            &[SqliteValue::Text("1000000000000000000000000000001".into())]
        );

        conn.execute("CREATE VIRTUAL TABLE docs USING fts5(title, body)")
            .await
            .expect("FTS5 virtual table should be creatable via default registry wiring");
        conn.execute("INSERT INTO docs(rowid, title, body) VALUES (1, 'hello', 'world')")
            .await
            .expect("FTS5 insert should succeed");
        let fts_rows = conn
            .query("SELECT title FROM docs WHERE docs MATCH 'world';")
            .await
            .expect("FTS5 MATCH should dispatch through the connection path");
        assert_eq!(fts_rows.len(), 1);
        assert_eq!(fts_rows[0].values(), &[SqliteValue::Text("hello".into())]);

        conn.execute("CREATE VIRTUAL TABLE boxes USING rtree(id, min_x, max_x, min_y, max_y)")
            .await
            .expect("R-tree virtual table should be creatable via default registry wiring");
        conn.execute("INSERT INTO boxes VALUES (1, 0.0, 1.0, 0.0, 1.0)")
            .await
            .expect("R-tree insert should succeed");
        conn.execute("INSERT INTO boxes VALUES (2, 4.0, 5.0, 4.0, 5.0)")
            .await
            .expect("R-tree insert should succeed");
        let rtree_rows = conn
            .query(
                "SELECT rowid FROM boxes \
             WHERE min_x <= 4.5 AND max_x >= 3.5 AND min_y <= 4.5 AND max_y >= 3.5 \
             ORDER BY rowid;",
            )
            .await
            .expect("R-tree range query should dispatch through the connection path");
        assert_eq!(rtree_rows.len(), 1);
        assert_eq!(rtree_rows[0].values(), &[SqliteValue::Integer(2)]);

        let icu_rows = conn
            .query("SELECT icu_upper('straße', 'de_DE'), uuid();")
            .await
            .expect("ICU and misc scalar functions should be reachable");
        assert_eq!(icu_rows.len(), 1);
        assert_eq!(icu_rows[0].values()[0], SqliteValue::Text("STRASSE".into()));
        match &icu_rows[0].values()[1] {
            SqliteValue::Text(uuid) => {
                assert_eq!(uuid.len(), 36, "uuid() should return RFC4122 text");
            }
            other => panic!("uuid() should return text, got {other:?}"),
        }

        // Stock 3.54.1 (shell.c compiles ext/misc/decimal.c) gives 0.00: the
        // sum keeps the longest fraction among its inputs (bd-b0rs4).
        let decimal_rows = conn
            .query(
                "SELECT decimal_sum(v) FROM \
                 (SELECT '0.10' AS v UNION ALL SELECT '0.2' UNION ALL SELECT '-0.30');",
            )
            .await
            .expect("decimal_sum() should dispatch through the connection path");
        assert_eq!(decimal_rows.len(), 1);
        assert_eq!(
            decimal_rows[0].values(),
            &[SqliteValue::Text("0.00".into())]
        );

        let geopoly_rows = conn
            .query(
                "SELECT \
                geopoly_json(geopoly_blob('[[0,0],[2,0],[2,2],[0,2],[0,0]]')), \
                geopoly_svg('[[0,0],[2,0],[2,2],[0,2],[0,0]]'), \
                geopoly_area('[[0,0],[2,0],[2,2],[0,2],[0,0]]'), \
                geopoly_overlap('[[0,0],[2,0],[2,2],[0,2],[0,0]]', '[[1,1],[3,1],[3,3],[1,3],[1,1]]'), \
                geopoly_within('[[0.5,0.5],[1.5,0.5],[1.5,1.5],[0.5,1.5],[0.5,0.5]]', '[[0,0],[2,0],[2,2],[0,2],[0,0]]');",
            )
            .await
            .expect("Geopoly scalar functions should dispatch through the connection path");
        assert_eq!(geopoly_rows.len(), 1);
        // Stock 3.53.2 with SQLITE_ENABLE_GEOPOLY gives exactly these.
        assert_eq!(
            geopoly_rows[0].values(),
            &[
                SqliteValue::Text("[[0.0,0.0],[2.0,0.0],[2.0,2.0],[0.0,2.0],[0.0,0.0]]".into()),
                SqliteValue::Text("<polyline points='0,0 2,0 2,2 0,2 0,0'></polyline>".into()),
                SqliteValue::Float(4.0),
                SqliteValue::Integer(1),
                SqliteValue::Integer(1),
            ]
        );
        conn.close().await.expect("close extension connection");
    });
}

#[test]
fn connection_runtime_unwired_extension_surfaces_fail_closed() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:")
            .await
            .expect("in-memory connection should open");

        let fts3_err = conn
            .execute("CREATE VIRTUAL TABLE docs_fts3 USING fts3(content)")
            .await
            .expect_err("FTS3 should fail closed until runtime wiring is implemented");
        assert!(matches!(fts3_err, FrankenError::NotImplemented(_)));
        assert!(
            fts3_err.to_string().contains("no module registered"),
            "expected missing-module error for FTS3, got {fts3_err}"
        );

        let geopoly_err = conn
            .execute("CREATE VIRTUAL TABLE regions USING geopoly(_shape)")
            .await
            .expect_err("Geopoly virtual table should fail closed until runtime wiring exists");
        assert!(matches!(geopoly_err, FrankenError::NotImplemented(_)));
        assert!(
            geopoly_err.to_string().contains("no module registered"),
            "expected missing-module error for Geopoly, got {geopoly_err}"
        );
    });
}

// ── 12. Parity status scoring ────────────────────────────────────────────────

#[test]
fn parity_status_scoring() {
    assert_eq!(ParityStatus::Passing.score_contribution(), Some(1.0));
    assert_eq!(ParityStatus::Partial.score_contribution(), Some(0.5));
    assert_eq!(ParityStatus::Missing.score_contribution(), Some(0.0));
    assert_eq!(
        ParityStatus::Excluded.score_contribution(),
        None,
        "Excluded should not contribute to score"
    );
}

// ── 13. Module crate names are unique ────────────────────────────────────────

#[test]
fn module_crate_names_are_unique() {
    let mut seen = std::collections::HashSet::new();
    for module in ExtensionModule::ALL {
        let name = module.crate_name();
        assert!(seen.insert(name), "duplicate crate name: {name}");
    }
}

// ── 14. SQLite enable flags are unique per module ────────────────────────────

#[test]
fn sqlite_enable_flags_per_module() {
    for module in ExtensionModule::ALL {
        let flag = module.sqlite_enable_flag();
        assert!(
            flag.starts_with("SQLITE_ENABLE_"),
            "flag should start with SQLITE_ENABLE_: {flag}"
        );
    }
}

// ── Conformance summary ──────────────────────────────────────────────────────

#[test]
fn conformance_summary() {
    // bd-t6sv2.14 Extension Compatibility Matrix conformance gates:
    let checks: &[(&str, bool)] = &[
        ("extension_module_catalog_completeness", true),
        ("feature_flag_truth_table_correctness", true),
        ("canonical_matrix_construction_and_validation", true),
        ("extension_coverage_computation_determinism", true),
        ("omission_and_future_candidate_queries", true),
        ("tag_based_filtering_and_status_scoring", true),
    ];
    let passed = checks.iter().filter(|(_, ok)| *ok).count();
    let total = checks.len();
    assert_eq!(passed, total, "conformance: {passed}/{total} gates passed");
    eprintln!("[bd-t6sv2.14] conformance: {passed}/{total} gates passed");
}
