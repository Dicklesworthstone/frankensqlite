//! bd-f333j, bd-rk242, bd-r48ts: builtin window functions are evaluated over
//! their frames as the pinned oracle (bundled SQLite 3.54.1) evaluates them.
//!
//! - bd-f333j: an aggregate over a moving frame keeps one running state per
//!   partition, stepping each row as it enters the frame and inverting it as
//!   it leaves; first_value, nth_value and last_value read their frame by
//!   position. Over 200,000 rows every shape answers within a deadline that a
//!   per-row recompute (rows x frame width) cannot meet: the base took 1 to
//!   20 s per shape at 10,000 rows, about 400 times that at 200,000.
//! - bd-rk242: the default frame with ORDER BY ends at the current row's last
//!   peer, so peers share one value, in the plain and the GROUP BY window
//!   paths alike.
//! - bd-r48ts: a running sum keeps stock's +Inf once reached, and its REAL
//!   (approximate) mode once a REAL has entered it.
//! - A row's arguments are evaluated once, as stock reads them back from its
//!   ephemeral table: a volatile argument is not drawn again per frame.
//!
//! Controls: explicit frames that already answered as stock, EXCLUDE frames
//! (a fresh state per row, NO OTHERS included), min/max over sliding frames,
//! empty and reversed frames, RANGE offsets over NULL, text and blob keys,
//! FILTER, the all-INTEGER overflow error and a refused frame. Each statement
//! runs one-shot and prepared twice, in memory and in a reopened file, and
//! must give stock's answer, which is pinned. Local-only target (no CI
//! allowlist).

use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, Instant};

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

struct Case {
    /// Every query orders its rows, so the row order is part of the answer.
    query: &'static str,
    /// Stock's answer, pinned so a moved oracle cannot pass unnoticed.
    pinned: &'static str,
}

const fn case(query: &'static str, pinned: &'static str) -> Case {
    Case { query, pinned }
}

const SETUP: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, k, x)",
    "INSERT INTO t(k, x) VALUES (1, 'a'), (1, 'b'), (2, 'c'), (3, NULL), (3, 'e'), (4, 'f')",
    "CREATE TABLE n(id INTEGER PRIMARY KEY, g, k, v)",
    "INSERT INTO n(g, k, v) VALUES (1, 1, 10), (1, 1, 20), (1, 2, 5), (1, NULL, 7), \
     (1, 3.5, -4), (1, 5, NULL), (2, 1, 3), (2, 4, 8), (2, 4, 1), (2, 9, 2), (2, NULL, 6)",
    "CREATE TABLE wf(id INTEGER PRIMARY KEY, v)",
    "INSERT INTO wf(v) VALUES (1e308), (1e308), (1.0), (2.0)",
    "CREATE TABLE wr(id INTEGER PRIMARY KEY, v)",
    "INSERT INTO wr(v) VALUES (0.5), (1), (9223372036854775807), (1), (-5)",
    "CREATE TABLE wo(id INTEGER PRIMARY KEY, v)",
    "INSERT INTO wo(v) VALUES (9223372036854775807), (1), (2)",
    // RANGE keys of every class: NULL, integers, a real, text, blobs.
    "CREATE TABLE mk(id INTEGER PRIMARY KEY, k, v)",
    "INSERT INTO mk(k, v) VALUES (NULL, 1), (NULL, 2), (-1, 3), (0, 4), (0.5, 5), (1, 6), \
     (2, 7), ('a', 8), ('B', 9), ('b', 10), (x'00', 11), (x'01', 12)",
    "CREATE TABLE g(a, b, x)",
    "INSERT INTO g VALUES (1, 10, 'p'), (1, 20, 'q'), (2, 30, 'r'), (2, 30, 's'), \
     (3, 40, NULL), (3, 50, 'u')",
    "CREATE TABLE vol(k INTEGER PRIMARY KEY, g, x)",
    "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 200) \
     INSERT INTO vol SELECT i, i % 3, i % 7 FROM c",
];

const CASES: &[Case] = &[
    // bd-rk242: the default ordered frame ends at the last peer.
    case(
        "SELECT id, last_value(x) OVER (ORDER BY k) FROM t ORDER BY id",
        "1|'b';2|'b';3|'c';4|'e';5|'e';6|'f'",
    ),
    // Control: the same frame spelled out answered as stock already.
    case(
        "SELECT id, last_value(x) OVER (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND \
         CURRENT ROW) FROM t ORDER BY id",
        "1|'b';2|'b';3|'c';4|'e';5|'e';6|'f'",
    ),
    case(
        "SELECT id, first_value(x) OVER (ORDER BY k DESC), last_value(x) OVER (ORDER BY k DESC) \
         FROM t ORDER BY id",
        "1|'f'|'b';2|'f'|'b';3|'f'|'c';4|'f'|'e';5|'f'|'e';6|'f'|'f'",
    ),
    // nth_value's N is read from the current row.
    case(
        "SELECT id, nth_value(x, 2) OVER (ORDER BY k), nth_value(x, id) OVER (ORDER BY k) \
         FROM t ORDER BY id",
        "1|'b'|'a';2|'b'|'b';3|'b'|'c';4|'b'|NULL;5|'b'|'e';6|'b'|'f'",
    ),
    case(
        "SELECT id, group_concat(x, ',') OVER (ORDER BY k), count(x) OVER (ORDER BY k), \
         count(*) OVER (ORDER BY k DESC NULLS LAST) FROM t ORDER BY id",
        "1|'a,b'|2|6;2|'a,b'|2|6;3|'a,b,c'|3|4;4|'a,b,c,e'|4|3;5|'a,b,c,e'|4|3;6|'a,b,c,e,f'|5|1",
    ),
    case(
        "SELECT id, sum(v) OVER (PARTITION BY g ORDER BY k), last_value(v) OVER (PARTITION BY g \
         ORDER BY k DESC NULLS FIRST), max(v) OVER (PARTITION BY g ORDER BY k), avg(v) OVER \
         (PARTITION BY g ORDER BY k) FROM n ORDER BY id",
        concat!(
            "1|37|20|20|12.333333333333334;2|37|20|20|12.333333333333334;3|42|5|20|10.5;",
            "4|7|7|7|7.0;5|38|-4|20|7.6;6|38|NULL|20|7.6;7|9|3|6|4.5;8|18|1|8|4.5;9|18|1|8|4.5;",
            "10|20|2|8|4.0;11|6|6|6|6.0"
        ),
    ),
    // The GROUP BY window path: every aggregate over the default ordered
    // frame shares its peers' value.
    case(
        "SELECT a, b, sum(b) OVER (ORDER BY a), count(*) OVER (ORDER BY a), group_concat(b, ',') \
         OVER (ORDER BY a) FROM g GROUP BY a, b ORDER BY a, b",
        concat!(
            "1|10|30|2|'10,20';1|20|30|2|'10,20';2|30|60|3|'10,20,30';",
            "3|40|150|5|'10,20,30,40,50';3|50|150|5|'10,20,30,40,50'"
        ),
    ),
    case(
        "SELECT a, b, max(b) OVER (ORDER BY a DESC), last_value(b) OVER (ORDER BY a), sum(b) \
         FILTER (WHERE b > 15) OVER (ORDER BY a) FROM g GROUP BY a, b ORDER BY a, b",
        "1|10|50|20|20;1|20|50|20|20;2|30|50|30|50;3|40|50|50|140;3|50|50|50|140",
    ),
    case(
        "SELECT a, count(*), sum(count(*)) OVER (ORDER BY count(*)) FROM g GROUP BY a ORDER BY a",
        "1|2|6;2|2|6;3|2|6",
    ),
    // Controls in the GROUP BY window path: explicit frames, nth_value,
    // lag and ntile.
    case(
        "SELECT a, sum(sum(b)) OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), \
         first_value(a) OVER (ORDER BY a DESC ROWS 1 PRECEDING), nth_value(sum(b), 2) OVER \
         (ORDER BY a), lag(a) OVER (ORDER BY a), ntile(2) OVER (ORDER BY a) FROM g GROUP BY a \
         ORDER BY a",
        "1|90|2|NULL|NULL|1;2|180|3|60|1|1;3|150|3|60|2|2",
    ),
    case(
        "SELECT a, max(b) OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), \
         group_concat(a, ',') OVER (ORDER BY a GROUPS BETWEEN CURRENT ROW AND 1 FOLLOWING \
         EXCLUDE CURRENT ROW), sum(b) OVER (ORDER BY a RANGE BETWEEN 1 PRECEDING AND CURRENT \
         ROW) FROM g GROUP BY a, b ORDER BY a, b",
        "1|10|'1,2'|30;1|20|'1,2'|30;2|30|'3,3'|60;3|40|'3'|120;3|50|'3'|120",
    ),
    // bd-r48ts: the running sum stays +Inf once reached ...
    case(
        "SELECT id, sum(v) OVER w, total(v) OVER w, avg(v) OVER w FROM wf WINDOW w AS (ORDER BY \
         id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY id",
        "1|1e308|1e308|1e308;2|inf|inf|inf;3|inf|inf|inf;4|inf|inf|inf",
    ),
    case(
        "SELECT id, sum(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), avg(v) \
         OVER (ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM wf ORDER BY id",
        "1|inf|1e308;2|inf|inf;3|inf|inf;4|inf|inf",
    ),
    // ... and REAL once a REAL entered it, where an exact frame sum would
    // overflow.
    case(
        "SELECT id, sum(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), avg(v) \
         OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM wr ORDER BY id",
        concat!(
            "1|0.5|0.5;2|1.5|0.75;3|9.223372036854776e18|4.611686018427388e18;",
            "4|9.223372036854776e18|4.611686018427388e18;5|-4.0|-2.0"
        ),
    ),
    // Control: an all-INTEGER frame sum that overflows is an error.
    case(
        "SELECT id, sum(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM wo \
         ORDER BY id",
        "ERR integer overflow",
    ),
    case(
        "SELECT id, total(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), \
         count(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM wo ORDER BY id",
        "1|9.223372036854776e18|1;2|9.223372036854776e18|2;3|3.0|2",
    ),
    // Explicit ROWS, GROUPS and RANGE frames with partitions, duplicate,
    // NULL and real keys, DESC and NULLS LAST.
    case(
        "SELECT id, sum(v) OVER (PARTITION BY g ORDER BY k ROWS BETWEEN 1 PRECEDING AND 2 \
         FOLLOWING), count(v) OVER (PARTITION BY g ORDER BY k GROUPS BETWEEN 1 PRECEDING AND \
         CURRENT ROW), sum(v) OVER (PARTITION BY g ORDER BY k RANGE BETWEEN 1 PRECEDING AND 1.5 \
         FOLLOWING) FROM n ORDER BY id",
        concat!(
            "1|42|3|35;2|31|3|35;3|21|3|31;4|37|1|7;5|1|2|-4;6|-4|1|NULL;7|18|2|3;8|14|3|9;",
            "9|11|3|9;10|3|3|2;11|17|1|6"
        ),
    ),
    case(
        "SELECT id, sum(v) OVER (ORDER BY k DESC RANGE BETWEEN 1 PRECEDING AND CURRENT ROW), \
         group_concat(v, ',') OVER (ORDER BY k NULLS LAST RANGE BETWEEN CURRENT ROW AND 2 \
         FOLLOWING), total(v) OVER (ORDER BY k RANGE BETWEEN 2 FOLLOWING AND 3 FOLLOWING) FROM n \
         ORDER BY id",
        concat!(
            "1|38|'10,20,3,5'|5.0;2|38|'10,20,3,5'|5.0;3|5|'5,-4,8,1'|9.0;4|13|'7,6'|13.0;",
            "5|5|'-4,8,1'|0.0;6|NULL|NULL|0.0;7|38|'10,20,3,5'|5.0;8|9|'8,1'|0.0;9|9|'8,1'|0.0;",
            "10|2|'2'|0.0;11|13|'7,6'|13.0"
        ),
    ),
    case(
        "SELECT id, group_concat(v, ',') OVER (ORDER BY k RANGE BETWEEN 1 PRECEDING AND 1 \
         FOLLOWING), count(*) OVER (ORDER BY k DESC RANGE BETWEEN 0.5 PRECEDING AND CURRENT ROW), \
         sum(v) OVER (ORDER BY k NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) \
         FROM mk ORDER BY id",
        concat!(
            "1|'1,2'|2|78;2|'1,2'|2|78;3|'3,4'|1|NULL;4|'3,4,5,6'|2|3;5|'4,5,6'|2|3;",
            "6|'4,5,6,7'|1|7;7|'6,7'|1|18;8|'8'|1|42;9|'9'|1|34;10|'10'|1|52;11|'11'|1|63;",
            "12|'12'|1|75"
        ),
    ),
    // EXCLUDE frames start each row from a fresh state.
    case(
        "SELECT id, sum(v) OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE \
         CURRENT ROW), group_concat(v, ',') OVER (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING \
         AND CURRENT ROW EXCLUDE GROUP), count(*) OVER (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND \
         1 FOLLOWING EXCLUDE TIES), first_value(v) OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND \
         1 FOLLOWING EXCLUDE CURRENT ROW), last_value(v) OVER (ORDER BY k GROUPS BETWEEN CURRENT \
         ROW AND 1 FOLLOWING EXCLUDE GROUP) FROM n ORDER BY id",
        concat!(
            "1|26|'7,6'|4|6|5;2|13|'7,6'|4|10|5;3|-1|'7,6,10,20,3'|5|3|-4;4|6|NULL|4|6|3;",
            "5|13|'7,6,10,20,3,5'|4|5|1;6|3|'7,6,10,20,3,5,-4,8,1'|4|1|2;7|25|'7,6'|4|20|5;",
            "8|-3|'7,6,10,20,3,5,-4'|3|-4|NULL;9|8|'7,6,10,20,3,5,-4'|3|8|NULL;",
            "10|NULL|'7,6,10,20,3,5,-4,8,1'|2|NULL|NULL;11|17|NULL|4|7|3"
        ),
    ),
    // EXCLUDE NO OTHERS too: no running +Inf carries into a finite frame.
    case(
        "SELECT id, sum(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE NO \
         OTHERS), avg(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE NO \
         OTHERS), total(v) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW \
         EXCLUDE CURRENT ROW) FROM wf ORDER BY id",
        "1|1e308|inf|0.0;2|inf|inf|1e308;3|1e308|3.333333333333333e307|inf;4|3.0|1.5|inf",
    ),
    // min/max: sliding frames, and frames that never drop a row.
    case(
        "SELECT id, max(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), min(v) \
         OVER (ORDER BY k RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING), max(v) OVER (ORDER BY id \
         ROWS UNBOUNDED PRECEDING), min(v) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND \
         1 FOLLOWING), max(v) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) \
         FROM n ORDER BY id",
        concat!(
            "1|10|3|10|10|20;2|20|3|20|5|20;3|20|3|20|5|8;4|20|6|20|-4|8;5|7|-4|20|-4|8;",
            "6|7|1|20|-4|8;7|3|3|20|-4|8;8|8|-4|20|-4|8;9|8|-4|20|-4|6;10|8|2|20|-4|6;",
            "11|6|6|20|-4|6"
        ),
    ),
    case(
        "SELECT id, max(x) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), min(x) \
         OVER (ORDER BY k), max(x) OVER (ORDER BY k ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) \
         FROM t ORDER BY id",
        "1|'b'|'a'|'c';2|'c'|'a'|'c';3|'c'|'a'|'e';4|'e'|'a'|'f';5|'f'|'a'|'f';6|'f'|'a'|NULL",
    ),
    case(
        "SELECT id, sum(v) FILTER (WHERE v > 4) OVER (PARTITION BY g ORDER BY id ROWS 1 \
         PRECEDING), count(*) FILTER (WHERE k IS NULL) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW \
         AND UNBOUNDED FOLLOWING), max(v) FILTER (WHERE g = 2) OVER (ORDER BY id ROWS BETWEEN 2 \
         PRECEDING AND CURRENT ROW) FROM n ORDER BY id",
        concat!(
            "1|10|2|NULL;2|30|2|NULL;3|25|2|NULL;4|12|2|NULL;5|7|1|NULL;6|NULL|1|NULL;",
            "7|NULL|1|3;8|8|1|8;9|8|1|8;10|NULL|1|8;11|6|1|6"
        ),
    ),
    case(
        "SELECT id, group_concat(x, '-') OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 \
         FOLLOWING), string_agg(x, '+') OVER (ORDER BY id DESC ROWS BETWEEN CURRENT ROW AND \
         UNBOUNDED FOLLOWING), count(x) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 \
         PRECEDING) FROM t ORDER BY id",
        concat!(
            "1|'a-b'|'a'|0;2|'a-b-c'|'b+a'|1;3|'b-c'|'c+b+a'|2;4|'c-e'|'c+b+a'|2;",
            "5|'e-f'|'e+c+b+a'|1;6|'e-f'|'f+e+c+b+a'|1"
        ),
    ),
    // Reversed (empty) frames; NULL keys keep their peers under a RANGE
    // offset.
    case(
        "SELECT id, sum(v) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 1 FOLLOWING), count(*) \
         OVER (ORDER BY k RANGE BETWEEN 2 FOLLOWING AND 1 FOLLOWING), first_value(v) OVER (ORDER \
         BY id ROWS BETWEEN 3 PRECEDING AND 5 PRECEDING) FROM n ORDER BY id",
        concat!(
            "1|NULL|0|NULL;2|NULL|0|NULL;3|NULL|0|NULL;4|NULL|2|NULL;5|NULL|0|NULL;6|NULL|0|NULL;",
            "7|NULL|0|NULL;8|NULL|0|NULL;9|NULL|0|NULL;10|NULL|0|NULL;11|NULL|2|NULL"
        ),
    ),
    case(
        "SELECT count(*) OVER (ORDER BY k RANGE BETWEEN 1 FOLLOWING AND 1 PRECEDING) FROM n",
        "ERR unsupported frame specification",
    ),
    // A row's arguments are evaluated once: a volatile argument is the same
    // value in every frame that holds its row, and an inverse removes what
    // its step added.
    case(
        "SELECT 'fv_whole', count(DISTINCT v) FROM (SELECT first_value(random()) OVER () AS v \
         FROM vol)",
        "'fv_whole'|1",
    ),
    case(
        "SELECT 'fv_rows', count(DISTINCT v) FROM (SELECT first_value(random()) OVER (ORDER BY k \
         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS v FROM vol)",
        "'fv_rows'|1",
    ),
    case(
        "SELECT 'lv_whole', count(DISTINCT v) FROM (SELECT last_value(random()) OVER (ORDER BY k \
         ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS v FROM vol)",
        "'lv_whole'|1",
    ),
    case(
        "SELECT 'nth_whole', count(DISTINCT v) FROM (SELECT nth_value(random(), 3) OVER (ORDER \
         BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS v FROM vol)",
        "'nth_whole'|1",
    ),
    case(
        "SELECT 'sum01_slide', min(s) >= 0 AND max(s) <= 2 FROM (SELECT sum(abs(random()) % 2) \
         OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM vol)",
        "'sum01_slide'|1",
    ),
    case(
        "SELECT 'cnt_slide', min(s) >= 0 AND max(s) <= 2 FROM (SELECT count(nullif(abs(random()) \
         % 2, 0)) OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM vol)",
        "'cnt_slide'|1",
    ),
    case(
        "SELECT 'sum01_range', min(s) >= 0 AND max(s) <= 3 FROM (SELECT sum(abs(random()) % 2) \
         OVER (ORDER BY k RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) AS s FROM vol)",
        "'sum01_range'|1",
    ),
    case(
        "SELECT 'sum01_running_mono', sum(s < ps) FROM (SELECT s, lag(s) OVER (ORDER BY k) AS ps \
         FROM (SELECT k, sum(abs(random()) % 2) OVER (ORDER BY k ROWS UNBOUNDED PRECEDING) AS s \
         FROM vol))",
        "'sum01_running_mono'|0",
    ),
    case(
        "SELECT 'max_running_mono', sum(v < pv) FROM (SELECT v, lag(v) OVER (ORDER BY k) AS pv \
         FROM (SELECT k, max(random()) OVER (ORDER BY k ROWS UNBOUNDED PRECEDING) AS v FROM vol))",
        "'max_running_mono'|0",
    ),
    case(
        "SELECT 'max_default_mono', sum(v < pv) FROM (SELECT v, lag(v) OVER (ORDER BY k) AS pv \
         FROM (SELECT k, max(random()) OVER (ORDER BY k) AS v FROM vol))",
        "'max_default_mono'|0",
    ),
    case(
        "SELECT 'sum_peer_same', count(*) FROM (SELECT g, count(DISTINCT v) AS d FROM (SELECT g, \
         sum(random() % 1000) OVER (ORDER BY g) AS v FROM vol) GROUP BY g) WHERE d > 1",
        "'sum_peer_same'|0",
    ),
    case(
        "SELECT 'gb_fv', count(DISTINCT v) FROM (SELECT first_value(random()) OVER () AS v FROM \
         vol GROUP BY g)",
        "'gb_fv'|1",
    ),
    case(
        "SELECT 'gb_lv_rows', count(DISTINCT v) FROM (SELECT last_value(random()) OVER (ORDER BY \
         x ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS v FROM vol GROUP BY x)",
        "'gb_lv_rows'|1",
    ),
    case(
        "SELECT 'gb_sum01_slide', min(s) >= 0 AND max(s) <= 2 FROM (SELECT sum(abs(random()) % \
         2) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM vol GROUP BY x)",
        "'gb_sum01_slide'|1",
    ),
];

const BIG_ROWS: u32 = 200_000;
/// A linear evaluation of all of `BIG_CASES` takes seconds in a debug build;
/// the per-row recompute takes over an hour for the first shape alone.
const BIG_DEADLINE: Duration = Duration::from_secs(300);

const BIG_SETUP: &[&str] = &[
    "CREATE TABLE big(k INTEGER PRIMARY KEY, x)",
    "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 200000) \
     INSERT INTO big SELECT i, i % 97 FROM c",
];

const BIG_CASES: &[Case] = &[
    case(
        "SELECT max(s), min(s), sum(s), count(*) FROM (SELECT sum(x) OVER (ORDER BY k ROWS \
         BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s FROM big)",
        "9599502|1|959857592530|200000",
    ),
    case(
        "SELECT max(s), min(s), sum(s), count(*) FROM (SELECT sum(x) OVER (ORDER BY k DESC ROWS \
         BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s FROM big)",
        "9599502|83|960052406972|200000",
    ),
    case(
        "SELECT max(s), min(s), sum(s), count(*) FROM (SELECT sum(x) OVER (ORDER BY k ROWS \
         BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS s FROM big)",
        "9599502|83|960052406972|200000",
    ),
    case(
        "SELECT max(s), min(s), sum(s), count(*) FROM (SELECT sum(x) OVER (ORDER BY k ROWS \
         BETWEEN 1000 PRECEDING AND CURRENT ROW) AS s FROM big)",
        "49071|1|9584834862|200000",
    ),
    case(
        "SELECT max(s), min(s), sum(s), count(*) FROM (SELECT sum(x) OVER (ORDER BY k RANGE \
         BETWEEN 1000 PRECEDING AND CURRENT ROW) AS s FROM big)",
        "49071|1|9584834862|200000",
    ),
    case(
        "SELECT max(s), min(s), sum(s), count(*) FROM (SELECT sum(x) OVER (ORDER BY k RANGE \
         BETWEEN UNBOUNDED PRECEDING AND 5 FOLLOWING) AS s FROM big)",
        "9599502|21|959905590005|200000",
    ),
    case(
        "SELECT max(s), min(s), sum(s), count(*) FROM (SELECT count(*) OVER (ORDER BY k ROWS \
         BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS s FROM big)",
        "200000|1|20000100000|200000",
    ),
    case(
        "SELECT max(s), min(s), sum(s), count(*) FROM (SELECT count(x) OVER (PARTITION BY k % 2 \
         ORDER BY k GROUPS BETWEEN 300 PRECEDING AND 200 FOLLOWING) AS s FROM big)",
        "501|201|100069500|200000",
    ),
    case(
        "SELECT max(s), min(s), sum(s), count(*) FROM (SELECT last_value(x) OVER (ORDER BY k / 3) \
         AS s FROM big)",
        "96|0|9599584|200000",
    ),
    case(
        "SELECT max(s), min(s), sum(s), count(*) FROM (SELECT first_value(x) OVER (ORDER BY k \
         ROWS BETWEEN 1000 PRECEDING AND 1000 FOLLOWING) AS s FROM big)",
        "96|0|9551887|200000",
    ),
    case(
        "SELECT max(s), min(s), sum(s), count(*) FROM (SELECT nth_value(x, 7) OVER (ORDER BY k \
         DESC RANGE BETWEEN 500 PRECEDING AND 500 FOLLOWING) AS s FROM big)",
        "96|0|9614194|200000",
    ),
    case(
        "SELECT max(s), min(s), sum(s), count(*) FROM (SELECT max(x) OVER (ORDER BY k ROWS \
         BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) - min(x) OVER (ORDER BY k DESC ROWS \
         UNBOUNDED PRECEDING) AS s FROM big)",
        "96|1|19191954|200000",
    ),
    case(
        "SELECT max(s), min(s), count(*) FROM (SELECT avg(x) OVER (PARTITION BY k % 2 ORDER BY k \
         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s FROM big)",
        "49.0|1.0|200000",
    ),
    // The GROUP BY window path over 50,001 groups.
    case(
        "SELECT max(s), min(s), sum(s), count(*) FROM (SELECT sum(sum(x)) OVER (ORDER BY k / 4 \
         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s FROM big GROUP BY k / 4)",
        "9599502|6|239975197561|50001",
    ),
    case(
        "SELECT max(s), min(s), sum(s), count(*) FROM (SELECT last_value(k / 4) OVER (ORDER BY \
         k / 8) AS s FROM big GROUP BY k / 4)",
        "50000|1|1250050000|50001",
    ),
    case(
        "SELECT max(s), min(s), sum(s), count(*) FROM (SELECT count(*) OVER (ORDER BY k / 4 RANGE \
         BETWEEN 100 PRECEDING AND 100 FOLLOWING) AS s FROM big GROUP BY k / 4)",
        "201|101|10040101|50001",
    ),
];

fn text_repr(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(text) => format!("'{text}'"),
        Err(_) => format!("t{bytes:?}"),
    }
}

fn frank_text(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => text_repr(s.as_bytes_direct()),
        SqliteValue::Blob(b) => format!("x{b:?}"),
    }
}

fn stock_text(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "NULL".to_owned(),
        ValueRef::Integer(n) => n.to_string(),
        ValueRef::Real(f) => format!("{f:?}"),
        ValueRef::Text(t) => text_repr(t),
        ValueRef::Blob(b) => format!("x{b:?}"),
    }
}

fn frank_outcome(rows: fsqlite_error::Result<Vec<fsqlite_core::connection::Row>>) -> String {
    match rows {
        Ok(rows) => rows
            .iter()
            .map(|row| {
                row.values()
                    .iter()
                    .map(frank_text)
                    .collect::<Vec<_>>()
                    .join("|")
            })
            .collect::<Vec<_>>()
            .join(";"),
        Err(error) => format!("ERR {error}"),
    }
}

/// The one-shot answer, then a prepared statement's first and second answer
/// (a statement that fails to prepare answers with that error each time).
async fn frank_outcomes(conn: &Connection, query: &str) -> [String; 3] {
    let direct = frank_outcome(conn.query(query).await);
    match conn.prepare(query).await {
        Ok(statement) => {
            let first = frank_outcome(statement.query().await);
            let second = frank_outcome(statement.query().await);
            [direct, first, second]
        }
        Err(error) => {
            let refused = format!("ERR {error}");
            [direct, refused.clone(), refused]
        }
    }
}

fn stock_outcome(conn: &rusqlite::Connection, query: &str) -> String {
    let run = || -> rusqlite::Result<Vec<String>> {
        let mut statement = conn.prepare(query)?;
        let columns = statement.column_count();
        let mut rows = statement.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            let mut fields = Vec::with_capacity(columns);
            for index in 0..columns {
                fields.push(stock_text(row.get_ref(index)?));
            }
            out.push(fields.join("|"));
        }
        Ok(out)
    };
    match run() {
        Ok(rows) => rows.join(";"),
        // A prepare-time error carries a token offset, and rusqlite's Display
        // appends " in <sql> at offset <n>" to it; compare the message alone.
        Err(
            rusqlite::Error::SqliteFailure(_, Some(message))
            | rusqlite::Error::SqlInputError { msg: message, .. },
        ) => format!("ERR {message}"),
        Err(error) => format!("ERR {error}"),
    }
}

/// Stock's answer to `case`, checked against its pin.
fn stock_answer(stock: &rusqlite::Connection, case: &Case) -> String {
    let answer = stock_outcome(stock, case.query);
    assert_eq!(
        answer, case.pinned,
        "stock's answer to `{}` moved",
        case.query
    );
    answer
}

/// Compare every answer of `case` with stock's, recording each disagreement.
async fn compare(
    frank: &Connection,
    stock: &rusqlite::Connection,
    case: &Case,
    storage: &str,
    failures: &mut Vec<String>,
) {
    let expected = stock_answer(stock, case);
    let [direct, first, second] = frank_outcomes(frank, case.query).await;
    for (how, got) in [
        ("query", direct),
        ("prepared", first),
        ("prepared again", second),
    ] {
        if got != expected {
            failures.push(format!(
                "{storage} {how} `{}`: fsqlite {got} / stock {expected}",
                case.query
            ));
        }
    }
}

async fn setup_both(frank: &Connection, stock: &rusqlite::Connection, setup: &[&str]) {
    for sql in setup {
        frank
            .execute(sql)
            .await
            .unwrap_or_else(|error| panic!("setup `{sql}`: {error}"));
        stock.execute_batch(sql).unwrap();
    }
}

fn assert_no_failures(failures: &[String]) {
    assert!(
        failures.is_empty(),
        "{} disagreement(s) with stock:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn bd_f333j_window_frames_answer_as_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut failures = Vec::new();

        let frank = Connection::open(":memory:").await.unwrap();
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        setup_both(&frank, &stock, SETUP).await;
        for case in CASES {
            compare(&frank, &stock, case, "memory", &mut failures).await;
        }

        let dir = tempfile::tempdir().unwrap();
        let frank_path = dir.path().join("frank.db");
        let frank_path = frank_path.to_str().unwrap();
        let stock_path = dir.path().join("stock.db");
        {
            let frank = Connection::open(frank_path).await.unwrap();
            let stock = rusqlite::Connection::open(&stock_path).unwrap();
            setup_both(&frank, &stock, SETUP).await;
        }
        for case in CASES {
            // A fresh connection per case keeps the reopened file's memory
            // mirror unloaded, so the storage-backed paths answer.
            let frank = Connection::open(frank_path).await.unwrap();
            let stock = rusqlite::Connection::open(&stock_path).unwrap();
            compare(&frank, &stock, case, "file", &mut failures).await;
        }

        assert_no_failures(&failures);
    });
}

#[test]
fn bd_f333j_window_frames_are_linear_in_the_partition() {
    let started = Instant::now();
    let (sender, receiver) = mpsc::channel();
    // fsqlite answers on its own thread, so an evaluation that is quadratic
    // in the partition fails the deadline instead of holding the test.
    std::thread::Builder::new()
        .name("bd_f333j_big".to_owned())
        .stack_size(16 << 20)
        .spawn(move || {
            asupersync::test_utils::run_test(move || async move {
                let frank = Connection::open(":memory:").await.unwrap();
                for sql in BIG_SETUP {
                    frank
                        .execute(sql)
                        .await
                        .unwrap_or_else(|error| panic!("setup `{sql}`: {error}"));
                }
                let mut answers = Vec::with_capacity(BIG_CASES.len());
                for case in BIG_CASES {
                    let query_started = Instant::now();
                    answers.push(frank_outcome(frank.query(case.query).await));
                    eprintln!(
                        "bd_f333j: {:.3} s for `{}`",
                        query_started.elapsed().as_secs_f64(),
                        case.query
                    );
                }
                // The receiver is gone only when the deadline already failed
                // the test.
                let _ = sender.send(answers);
            });
        })
        .unwrap();

    let stock = rusqlite::Connection::open_in_memory().unwrap();
    for sql in BIG_SETUP {
        stock.execute_batch(sql).unwrap();
    }
    let expected: Vec<String> = BIG_CASES
        .iter()
        .map(|case| stock_answer(&stock, case))
        .collect();

    let answers = match receiver.recv_timeout(BIG_DEADLINE.saturating_sub(started.elapsed())) {
        Ok(answers) => answers,
        Err(RecvTimeoutError::Timeout) => panic!(
            "fsqlite did not answer the {} window shapes over {BIG_ROWS} rows within {} s \
             (the per-row frame recompute is quadratic in the partition)",
            BIG_CASES.len(),
            BIG_DEADLINE.as_secs()
        ),
        Err(RecvTimeoutError::Disconnected) => {
            panic!("the fsqlite thread failed before answering (its panic is printed above)")
        }
    };
    let failures: Vec<String> = BIG_CASES
        .iter()
        .zip(expected.iter().zip(&answers))
        .filter(|(_, (expected, got))| expected != got)
        .map(|(case, (expected, got))| {
            format!("`{}`: fsqlite {got} / stock {expected}", case.query)
        })
        .collect();
    assert_no_failures(&failures);
    eprintln!(
        "bd_f333j: {} shapes over {BIG_ROWS} rows answered in {:.1} s",
        BIG_CASES.len(),
        started.elapsed().as_secs_f64()
    );
}
