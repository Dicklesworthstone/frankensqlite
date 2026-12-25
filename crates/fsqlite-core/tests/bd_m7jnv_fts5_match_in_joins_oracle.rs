#![recursion_limit = "512"]
#![cfg(feature = "ext-fts5")]

//! bd-m7jnv: only an FTS5 table's index can answer a MATCH. In a join, fsqlite
//! asked it for the first FROM source alone; the MATCH of any other source was
//! judged per joined row by comparing words of the column text, which knows no
//! tokenizer, no phrase, no NOT and no NEAR. So `docs JOIN docs_fts ... WHERE
//! docs_fts MATCH '"hello world"'` lost rows, and a MATCH in ON, one under OR
//! or one whose pattern reads another table was an error.
//!
//! SQLite documents `f = 'query'` and `f('query')` as other spellings of
//! `f MATCH 'query'`; fsqlite knew neither.
//!
//! Every statement is compared, rows in order, with rusqlite's bundled SQLite
//! 3.54.1: in memory, in a file, and after the file was reopened, where the
//! index is read from its shadow tables; each time ad hoc and prepared.
//!
//! The data is chosen so that comparing words cannot answer: a stemmer
//! (`running` finds `run`), punctuation inside a phrase, a diacritic, a
//! phrase that spans no column, a prefix of a word that is not a token.
//!
//! Not covered, and not claimed: a MATCH in WHERE on the side an outer join
//! extends with NULLs, one in the result list, and one under OR, NOT or CASE.
//! fsqlite answers these from the index; SQLite refuses them with "unable to
//! use function MATCH in the requested context" (bd-b6sbq). Nor `f = 'query'`
//! where SQLite does not ask the index and finds nothing (in WHERE on such a
//! side, under OR or NOT) and `f('query')` in a FULL JOIN or a LEFT JOIN with
//! USING: fsqlite refuses these. It also refuses to group by `highlight()`,
//! `snippet()` or `bm25()`, which SQLite does.

use fsqlite_core::connection::{Connection, Row};
use fsqlite_types::value::SqliteValue;

/// `f` stems and holds its own text, `g` reads its text from `docs`.
const SCHEMA: &str = "\
CREATE TABLE docs(id INTEGER PRIMARY KEY, title, body, kind);\
INSERT INTO docs VALUES \
  (1, 'Hello, world', 'one running', 'x'), \
  (2, 'the café is open', 'two walks', 'x'), \
  (3, 'one twofold', 'Hello. World!', 'y'), \
  (4, 'state-of-the-art', 'run', 'y'), \
  (5, 'plain hello world', NULL, 'z'), \
  (6, 'xoney world hello', 'ones', 'z');\
CREATE VIRTUAL TABLE f USING fts5(title, body, tokenize='porter');\
INSERT INTO f(rowid, title, body) SELECT id, title, body FROM docs;\
CREATE VIRTUAL TABLE g USING fts5(title, body, content='docs', content_rowid='id');\
INSERT INTO g(rowid, title, body) SELECT id, title, body FROM docs;\
CREATE TABLE q(id INTEGER PRIMARY KEY, term);\
INSERT INTO q VALUES (1, 'running'), (2, '\"hello world\"'), (3, 'zzz');\
CREATE TABLE bad(id INTEGER PRIMARY KEY, term);\
INSERT INTO bad VALUES (1, 'running'), (2, 'hello'), (3, '('), (4, NULL);\
CREATE TABLE none(id INTEGER PRIMARY KEY, term);";

/// Both engines must return the same rows. `@T@` is replaced by `f` and `g`.
const STATEMENTS: &[&str] = &[
    // The FTS5 table is the second source.
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH '\"hello world\"' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'hello world' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'cafe' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'one NOT two' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH '\"state of the art\"' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'running' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'NEAR(hello world)' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'two*' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'title:one' ORDER BY 1",
    "SELECT d.id FROM docs d, @T@ WHERE @T@.rowid = d.id AND @T@ MATCH 'one' AND d.kind <> 'x' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ a ON a.rowid = d.id WHERE @T@ MATCH 'hello' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ a ON a.rowid = d.id WHERE a.@T@ MATCH 'hello' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ a ON a.rowid = d.id WHERE a.title MATCH 'hello' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE kind IS NOT NULL AND @T@.body MATCH 'hello' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'one' AND @T@ MATCH 'hello' ORDER BY 1",
    // It is the first one, as before.
    "SELECT d.id FROM @T@ JOIN docs d ON @T@.rowid = d.id WHERE @T@ MATCH '\"hello world\"' ORDER BY 1",
    "SELECT a.rowid FROM @T@ AS a WHERE a.@T@ MATCH 'hello' ORDER BY 1",
    // Three sources, two of them the same FTS5 table.
    "SELECT q.id, d.id FROM q, docs d, @T@ WHERE @T@.rowid = d.id AND @T@ MATCH 'run' AND q.id = 1 ORDER BY 2",
    "SELECT a.rowid, b.rowid FROM @T@ a JOIN @T@ b ON a.rowid < b.rowid \
     WHERE a.title MATCH 'hello' AND b.body MATCH 'hello' ORDER BY 1, 2",
    "SELECT a.rowid, b.rowid FROM @T@ a JOIN @T@ b ON a.rowid = b.rowid \
     WHERE a.@T@ MATCH 'hello' AND b.@T@ MATCH 'one' ORDER BY 1",
    "SELECT f.rowid, g.rowid FROM f JOIN g ON f.rowid = g.rowid WHERE f MATCH 'running' AND g MATCH 'one' ORDER BY 1",
    // The result goes through a grouping, a sort, a compound or a subquery.
    "SELECT count(*), max(d.id) FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH '\"hello world\"'",
    "SELECT d.kind, count(*) FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'hello OR run' GROUP BY d.kind ORDER BY 1",
    "SELECT count(*) FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'hello' HAVING count(*) > 1",
    "SELECT DISTINCT d.kind FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'hello' ORDER BY 1",
    "SELECT d.id, row_number() OVER (ORDER BY d.id) FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'hello' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'hello' ORDER BY d.id DESC LIMIT 2",
    "SELECT rowid FROM @T@ WHERE @T@ MATCH 'open' UNION SELECT d.id FROM docs d JOIN @T@ a ON a.rowid = d.id \
     WHERE @T@ MATCH '\"hello world\"' ORDER BY 1",
    "WITH m AS (SELECT d.id AS id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'cafe') SELECT * FROM m",
    "SELECT id FROM docs WHERE id IN (SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'cafe')",
    "SELECT id FROM docs d WHERE EXISTS (SELECT 1 FROM @T@ WHERE @T@ MATCH '\"hello world\"' AND rowid = d.id) ORDER BY 1",
    "SELECT q.id, (SELECT group_concat(d.id) FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH q.term) FROM q ORDER BY 1",
    // rank and the auxiliary functions see the joined table's query.
    "SELECT d.id, highlight(@T@, 0, '[', ']') FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH '\"hello world\"' ORDER BY 1",
    "SELECT d.id, rank < 0, bm25(@T@) < 0 FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'hello' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'title:hello OR body:hello' ORDER BY rank, 1",
    // There is no rank in a row that the outer join filled up.
    "SELECT d.id, @T@.rowid, @T@.rank < 0 FROM docs d LEFT JOIN @T@ ON @T@.rowid = d.id AND @T@ MATCH 'running' ORDER BY 1",
    "SELECT d.id, typeof(rank) FROM docs d LEFT JOIN @T@ ON @T@.rowid = d.id AND @T@ MATCH 'hello' ORDER BY rank IS NULL, 1",
    // The MATCH is in ON.
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id AND @T@ MATCH 'running' ORDER BY 1",
    "SELECT d.id FROM @T@ JOIN docs d ON @T@.rowid = d.id AND @T@ MATCH 'running' ORDER BY 1",
    "SELECT d.id, a.rowid FROM docs d LEFT JOIN @T@ a ON a.rowid = d.id AND @T@ MATCH 'running' ORDER BY 1",
    "SELECT d.id, a.title FROM docs d LEFT JOIN @T@ a ON a.rowid = d.id AND @T@ MATCH 'one NOT two' ORDER BY 1",
    "SELECT @T@.rowid, d.id FROM docs d RIGHT JOIN @T@ ON d.id = @T@.rowid AND @T@ MATCH 'running' ORDER BY 1",
    "SELECT @T@.rowid, d.id FROM docs d FULL JOIN @T@ ON d.id = @T@.rowid AND @T@ MATCH 'running' ORDER BY 1, 2",
    "SELECT d.id, q.id FROM docs d JOIN (q JOIN @T@ ON @T@ MATCH 'hello' AND q.id = 1) ON @T@.rowid = d.id ORDER BY 1",
    // The pattern is computed, or reads another table's row.
    "SELECT rowid FROM @T@ WHERE @T@ MATCH 'hel' || '*' ORDER BY 1",
    "SELECT rowid FROM @T@ WHERE @T@ MATCH lower('RUNNING') ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH lower('RUNNING') ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id AND @T@ MATCH (SELECT term FROM q WHERE id = 2) ORDER BY 1",
    "SELECT q.id, @T@.rowid FROM q JOIN @T@ ON @T@ MATCH q.term ORDER BY 1, 2",
    "SELECT q.id, @T@.rowid FROM q, @T@ WHERE @T@ MATCH q.term AND q.id < 3 ORDER BY 1, 2",
    "SELECT q.id, a.rowid FROM q LEFT JOIN @T@ a ON @T@ MATCH q.term ORDER BY 1, 2",
    "SELECT q.id, @T@.rowid FROM q JOIN @T@ ON @T@.body MATCH q.term ORDER BY 1, 2",
    "SELECT q.id, @T@.rowid FROM q JOIN @T@ ON @T@ MATCH 'body:' || q.term ORDER BY 1, 2",
    "SELECT q.id, d.id, @T@.rowid FROM q JOIN docs d JOIN @T@ ON @T@ MATCH q.term || ' ' || d.kind ORDER BY 1, 2, 3",
    "SELECT q.id, (SELECT count(*) FROM @T@ WHERE @T@ MATCH q.term) FROM q ORDER BY 1",
    // A bad query that no row reaches is not reported.
    "SELECT bad.id, @T@.rowid FROM bad JOIN @T@ ON @T@ MATCH bad.term WHERE bad.id < 3 ORDER BY 1, 2",
    "SELECT none.id, a.rowid FROM none LEFT JOIN @T@ a ON @T@ MATCH '('",
    "SELECT none.id, @T@.rank FROM none LEFT JOIN @T@ ON @T@ MATCH '('",
    "SELECT none.id, @T@.rowid FROM none CROSS JOIN @T@ WHERE @T@ MATCH '('",
    "SELECT q.id, @T@.rowid FROM q JOIN none ON none.id = q.id LEFT JOIN @T@ ON @T@ MATCH '('",
    "SELECT none.id, x.rowid FROM none LEFT JOIN @T@('(', 'bad spec') x",
    // The query is an equality with the hidden column.
    "SELECT rowid FROM @T@ WHERE @T@ = 'running' ORDER BY 1",
    "SELECT rowid, rank < 0 FROM @T@ WHERE '\"hello world\"' = @T@.@T@ ORDER BY rank, 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE (@T@) = ('one NOT two') AND d.kind <> 'x' ORDER BY 1",
    "SELECT d.id, a.title FROM docs d LEFT JOIN @T@ a ON a.rowid = d.id AND @T@ = 'one NOT two' ORDER BY 1",
    "SELECT d.id, @T@.rowid FROM docs d RIGHT JOIN @T@ ON @T@.rowid = d.id AND @T@ = 'running' ORDER BY 2",
    "SELECT d.id, @T@.rowid FROM docs d FULL JOIN @T@ ON @T@.rowid = d.id AND @T@ = 'running' ORDER BY 1, 2",
    "SELECT @T@.rowid, q.id FROM @T@ LEFT JOIN q ON q.id = @T@.rowid WHERE @T@ = 'running' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id JOIN q ON q.id = d.id AND @T@ = 'hello' ORDER BY 1",
    "SELECT d.id FROM docs d LEFT JOIN (q JOIN @T@ ON @T@ = 'running' AND q.id = 1) ON @T@.rowid = d.id ORDER BY 1",
    "SELECT q.id, @T@.rowid FROM q JOIN @T@ ON @T@ = q.term ORDER BY 1, 2",
    "SELECT q.id, (SELECT count(*) FROM @T@ WHERE @T@ = q.term) FROM q ORDER BY 1",
    "SELECT rowid FROM @T@ WHERE @T@ = 'hello' AND @T@ MATCH 'one' ORDER BY 1",
    "SELECT rowid FROM @T@ WHERE @T@ = 5",
    // It is an argument.
    "SELECT rowid, title FROM @T@('running') ORDER BY 1",
    "SELECT x.rowid FROM main.@T@('\"hello world\"') AS x WHERE x.rowid > 1 ORDER BY x.rank, 1",
    "SELECT highlight(@T@, 0, '[', ']') FROM @T@('\"hello world\"') ORDER BY rowid",
    "SELECT d.id, x.rowid FROM docs d JOIN @T@('hello') x ON x.rowid = d.id ORDER BY 1",
    "SELECT d.id, x.rowid FROM docs d, @T@('hello') x WHERE x.rowid = d.id ORDER BY 1",
    "SELECT d.id, x.rowid FROM docs d LEFT JOIN @T@('hello') x ON x.rowid = d.id ORDER BY 1",
    "SELECT d.id, x.rowid FROM docs d RIGHT JOIN @T@('hello') x ON x.rowid = d.id AND d.id > 1 ORDER BY 2",
    "SELECT d.id, x.rowid FROM @T@('hello') x RIGHT JOIN docs d ON x.rowid = d.id ORDER BY 1",
    "SELECT title, x.rowid FROM docs d JOIN @T@('hello') x USING (title) ORDER BY 2",
    "SELECT x.rowid FROM docs d NATURAL JOIN @T@('hello') x ORDER BY 1",
    "SELECT q.id, x.rowid FROM q JOIN @T@(q.term) x ORDER BY 1, 2",
    "SELECT q.id, x.rowid FROM q LEFT JOIN @T@(q.term) x ORDER BY 1, 2",
    "SELECT q.id, (SELECT count(*) FROM @T@(q.term)) FROM q ORDER BY 1",
    "SELECT a.rowid, a.rank < 0, b.rank < 0 FROM @T@('hello') a JOIN @T@('one') b ON a.rowid = b.rowid ORDER BY 1",
    "SELECT d.id FROM docs d JOIN (q JOIN @T@('hello') x ON q.id = 1) ON x.rowid = d.id ORDER BY 1",
    "SELECT count(*) FROM @T@()",
    "WITH m AS (SELECT rowid AS id FROM @T@('cafe')) SELECT * FROM m",
    "SELECT id FROM docs WHERE id IN (SELECT rowid FROM @T@('cafe'))",
    // The ranking function, too, has three spellings.
    "SELECT rowid FROM @T@('hello', 'bm25(1.0, 100.0)') ORDER BY rank, 1",
    "SELECT rowid FROM @T@ WHERE @T@ = 'hello' AND rank = 'bm25(1.0, 100.0)' ORDER BY rank, 1",
    "SELECT rowid FROM @T@ WHERE @T@ MATCH 'hello' AND rank MATCH 'bm25(100.0, 1.0)' ORDER BY rank, 1",
    "SELECT a.rowid FROM docs d JOIN @T@('hello', 'bm25(1.0, 100.0)') a ON a.rowid = d.id ORDER BY a.rank, 1",
    "SELECT a.rowid, a.rank < b.rank FROM @T@('hello', 'bm25(1.0, 9.0)') a \
     JOIN @T@('hello', 'bm25(9.0, 1.0)') b ON a.rowid = b.rowid ORDER BY 1",
    "SELECT a.rowid, @T@.rank < a.rank FROM @T@('hello', 'bm25(1.0, 9.0)') \
     JOIN @T@('hello', 'bm25(9.0, 1.0)') a ON a.rowid = @T@.rowid ORDER BY 1",
    "SELECT rowid FROM @T@('hello', 'nosuch()') ORDER BY 1",
    "SELECT rowid FROM @T@ WHERE rank = 5 ORDER BY 1",
    // Aggregates and groups read rank. `*` does not show it, and another
    // table's column or a result's name of that name is what it says.
    "SELECT min(rank) < 0, count(*) FROM @T@ WHERE @T@ MATCH 'one'",
    "SELECT round(min(rank), 9), round(avg(@T@.rank), 9) FROM @T@ WHERE @T@ MATCH 'one OR hello'",
    "SELECT sum(rank) < 0 FROM @T@ WHERE @T@ MATCH 'one' HAVING count(*) > 1",
    "SELECT count(*), typeof(min(rank)) FROM @T@ WHERE @T@ MATCH 'zzz'",
    "SELECT rank < 0, count(*) FROM @T@ WHERE @T@ MATCH 'one' GROUP BY 1",
    "SELECT count(DISTINCT rank) > 0, max(rank) FILTER (WHERE rowid > 1) < 0 FROM @T@ WHERE @T@ MATCH 'one'",
    "SELECT max(d.id), min(rank) < 0, max(@T@.rank) < 0 FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'one'",
    "SELECT d.kind, min(rank) < 0 FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'one' GROUP BY d.kind ORDER BY 1",
    "SELECT d.kind, count(*) FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'one' \
     GROUP BY d.kind HAVING min(rank) < 0 ORDER BY min(rank), 1",
    "SELECT q.id, sum(@T@.rank) < 0 FROM q LEFT JOIN @T@ ON @T@ MATCH 'one' AND @T@.rowid = q.id GROUP BY q.id ORDER BY 1",
    "SELECT * FROM (SELECT @T@.*, min(rank) < 0 FROM @T@ WHERE @T@ MATCH 'cafe')",
    "SELECT max(p.rank), min(@T@.rank) < 0 FROM (SELECT 1 AS id, 5 AS rank) p JOIN @T@ ON @T@.rowid = p.id WHERE @T@ MATCH 'one'",
    "SELECT -d.id AS rank FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'one' GROUP BY d.id ORDER BY rank",
    "SELECT rowid, rank < 0, h FROM (SELECT rowid, rank, highlight(@T@, 0, '[', ']') AS h FROM @T@ WHERE @T@ MATCH 'one') \
     WHERE h LIKE '[%' ORDER BY rank, 1",
    // So do window functions, which can also rank and mark on their own.
    "SELECT rowid, row_number() OVER (ORDER BY rowid) FROM @T@ WHERE @T@ MATCH 'one' ORDER BY 1",
    "SELECT rowid, row_number() OVER (ORDER BY rank, rowid) FROM @T@ WHERE @T@ MATCH 'one' ORDER BY 2",
    "SELECT rowid, rank() OVER (ORDER BY bm25(@T@, 1.0, 9.0), rowid) FROM @T@ WHERE @T@ MATCH 'one' ORDER BY 1",
    "SELECT rowid, max(bm25(@T@)) OVER () < 0 FROM @T@ WHERE @T@ MATCH 'one' ORDER BY 1",
    "SELECT rowid, count(*) OVER (PARTITION BY highlight(@T@, 0, '[', ']') LIKE '%[%') FROM @T@ WHERE @T@ MATCH 'one' ORDER BY 1",
    "SELECT rowid, max(highlight(@T@, 0, '[', ']')) FILTER (WHERE rank < 0) OVER (ORDER BY rowid) FROM @T@ WHERE @T@ MATCH 'one' ORDER BY 1",
    "SELECT d.id, max(rank) OVER () < 0 FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'one' ORDER BY 1",
    "SELECT d.id, row_number() OVER (PARTITION BY d.kind ORDER BY rank, d.id) FROM docs d \
     JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'one' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'one' ORDER BY row_number() OVER (ORDER BY @T@.rank, d.id)",
    "SELECT d.kind, count(*), rank() OVER (ORDER BY min(rank), d.kind) FROM docs d \
     JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'one' GROUP BY d.kind ORDER BY 1",
    "SELECT *, row_number() OVER (ORDER BY rank) FROM @T@ WHERE @T@ MATCH 'cafe'",
    // No MATCH searches the table: nothing ranks, nothing is marked.
    "SELECT rowid, rank, highlight(@T@, 0, '[', ']'), bm25(@T@), bm25(@T@, 2.0) FROM @T@ ORDER BY 1",
    "SELECT rowid, snippet(@T@, 1, '[', ']', '~', 2), snippet(@T@, -1, '[', ']', '~', 2) FROM @T@ ORDER BY 1",
    "SELECT rowid FROM @T@ ORDER BY bm25(@T@), rowid DESC",
    "SELECT rowid, rank FROM @T@ ORDER BY rank, rowid DESC",
    "SELECT count(*), min(rank), max(rank) FROM @T@",
    "SELECT rowid FROM @T@ WHERE rank < 0",
    "SELECT rowid FROM @T@ WHERE title LIKE '%one%' AND rank IS NULL ORDER BY 1",
    "SELECT d.id, highlight(@T@, 0, '[', ']'), rank FROM docs d JOIN @T@ ON @T@.rowid = d.id ORDER BY 1",
    "SELECT d.id, @T@.rank FROM docs d LEFT JOIN @T@ ON @T@.rowid = d.id AND d.id > 3 ORDER BY 1",
    "SELECT a.rowid, a.rank < 0, b.rank FROM @T@ a JOIN @T@ b ON a.rowid = b.rowid WHERE a.@T@ MATCH 'one' ORDER BY 1",
    // An argument is read as the type it stands for.
    "SELECT rowid, highlight(@T@, 7, '[', ']'), highlight(@T@, -1, '[', ']'), highlight(@T@, NULL, '[', ']'), \
     highlight(@T@, 0, NULL, ']'), highlight(@T@, 0, '[', NULL), highlight(@T@, 'x', 1, 2.5) \
     FROM @T@ WHERE @T@ MATCH 'one' ORDER BY 1",
    "SELECT rowid, snippet(@T@, NULL, NULL, ']', NULL, 1), snippet(@T@, 1, '[', ']', '~', 0), \
     snippet(@T@, 0, '[', ']', '~', -3), snippet(@T@, 1, '[', ']', '~', 'x'), snippet(@T@, -5, '[', ']', '~', 100) \
     FROM @T@ WHERE @T@ MATCH 'one' ORDER BY 1",
    "SELECT rowid, round(bm25(@T@, NULL), 9), round(bm25(@T@, 'x', '2abc'), 9), round(bm25(@T@, 2, x'32', 9), 9) \
     FROM @T@ WHERE @T@ MATCH 'one' ORDER BY 1",
    "SELECT DISTINCT highlight(@T@, 0, '[', ']') FROM @T@ WHERE @T@ MATCH 'one' ORDER BY 1",
    "SELECT rowid FROM @T@ WHERE @T@ MATCH 'one' AND highlight(@T@, 0, '[', ']') LIKE '[%' ORDER BY 1",
    // An alias may qualify the name by which the functions know the table, but
    // does not replace it. `rank` is a column like any other.
    "SELECT rowid FROM @T@ AS a WHERE @T@ MATCH 'hello' ORDER BY bm25(@T@, 1.0, 5.0), 1",
    "SELECT \"a\".\"rowid\" FROM \"@T@\" AS \"a\" WHERE (\"@T@\" MATCH 'hello') ORDER BY bm25(\"@T@\", 5.0, 1.0), 1",
    "SELECT rowid, bm25(a.@T@) < 0, highlight(a.@T@, 0, '[', ']'), snippet(a.@T@, 1, '[', ']', '~', 2) \
     FROM @T@ a WHERE a.@T@ MATCH 'hello' ORDER BY -bm25(a.@T@), a.rank, 1",
    "SELECT rowid FROM @T@ WHERE @T@ MATCH 'hello' ORDER BY highlight(@T@.@T@, 0, '<', '>'), 1",
    "SELECT rowid FROM @T@ a WHERE @T@ MATCH 'one' AND bm25(a.@T@) < 0 ORDER BY highlight(@T@, 1, '<', '>'), 1",
    "SELECT rowid AS r FROM @T@ a WHERE @T@ MATCH 'hello' ORDER BY round(bm25(@T@), 9) * r, 1",
    "SELECT d.id FROM docs d JOIN @T@ a ON a.rowid = d.id WHERE @T@ MATCH 'hello' ORDER BY bm25(@T@) * d.id, 1",
    "SELECT a.rowid FROM @T@ a JOIN @T@ b ON a.rowid = b.rowid \
     WHERE a.@T@ MATCH 'hello' AND b.@T@ MATCH 'one' ORDER BY bm25(b.@T@), highlight(a.@T@, 0, '[', ']')",
    "SELECT rowid, row_number() OVER (ORDER BY bm25(a.@T@), rowid) FROM @T@ a WHERE @T@ MATCH 'one' ORDER BY 1",
    "SELECT a.title AS f, a.body AS g FROM @T@ a WHERE @T@ MATCH 'one' ORDER BY a.rowid",
    "SELECT a.rowid FROM @T@ b JOIN @T@ a ON a.rowid = b.rowid WHERE b.@T@ MATCH 'hello' ORDER BY b.rank, 1",
];

const NO_MATCH: &str = "unable to use function MATCH in the requested context";
const UNFINISHED: &str = "fts5: syntax error near \"\"";

/// Both engines must refuse these, with this text.
const REFUSED: &[(&str, &str)] = &[
    (
        "SELECT a.rowid FROM @T@ a JOIN @T@ b ON a.rowid = b.rowid WHERE @T@ MATCH 'hello'",
        "ambiguous column name: @T@",
    ),
    ("SELECT rowid FROM @T@ WHERE @T@ MATCH title", NO_MATCH),
    ("SELECT * FROM docs a, docs b WHERE a.title MATCH b.title", NO_MATCH),
    ("SELECT id FROM docs WHERE title MATCH 'hello'", NO_MATCH),
    ("SELECT match('a', 'b')", NO_MATCH),
    ("SELECT match('a')", "wrong number of arguments to function match()"),
    ("SELECT d.id FROM docs d JOIN @T@ a ON a.rowid = d.id WHERE a MATCH 'hello'", "no such column: a"),
    ("SELECT bad.id, @T@.rowid FROM bad JOIN @T@ ON @T@ MATCH bad.term ORDER BY 1", UNFINISHED),
    ("SELECT bad.id, a.rowid FROM bad LEFT JOIN @T@ a ON @T@ MATCH bad.term WHERE bad.id = 4", UNFINISHED),
    ("SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'hello AND'", UNFINISHED),
    ("SELECT q.id, a.rowid FROM q LEFT JOIN @T@ a ON @T@ MATCH '('", UNFINISHED),
    ("SELECT q.id, @T@.rank FROM q LEFT JOIN @T@ ON @T@ MATCH '('", UNFINISHED),
    ("SELECT q.id, @T@.rowid FROM q CROSS JOIN @T@ WHERE @T@ MATCH '('", UNFINISHED),
    ("SELECT none.id, @T@.rowid FROM none JOIN @T@ ON @T@ MATCH '('", UNFINISHED),
    (
        "SELECT d.id, bm25(@T@) FROM docs d LEFT JOIN @T@ ON @T@.rowid = d.id AND @T@ MATCH 'running'",
        "no such cursor: 0",
    ),
    ("SELECT rowid FROM @T@ WHERE @T@ = '('", UNFINISHED),
    ("SELECT x.rowid FROM @T@ x WHERE x = 'hello'", "no such column: x"),
    ("SELECT rowid FROM @T@('')", UNFINISHED),
    ("SELECT rowid FROM @T@(NULL)", UNFINISHED),
    ("SELECT rowid FROM @T@('hello', 'x', 3)", "too many arguments on @T@() - max 2"),
    ("SELECT * FROM docs('x')", "'docs' is not a function"),
    ("WITH @T@ AS (SELECT 1) SELECT * FROM @T@('x')", "'@T@' is not a function"),
    ("SELECT rowid FROM @T@('hello', 'bad spec')", "parse error in rank function: bad spec"),
    ("SELECT rowid FROM @T@('hello', NULL)", "parse error in rank function: "),
    ("SELECT rowid FROM @T@ WHERE @T@ MATCH 'hello' AND rank = 5", "parse error in rank function: 5"),
    ("SELECT rowid FROM @T@('hello', 'nosuch()') ORDER BY rank", "no such function: nosuch"),
    ("SELECT min(rank) FROM @T@('hello', 'nosuch()')", "no such function: nosuch"),
    (
        "SELECT group_concat(highlight(@T@, 0, '[', ']')) FROM @T@ WHERE @T@ MATCH 'one'",
        "unable to use function highlight in the requested context",
    ),
    (
        "SELECT total(bm25(@T@)) FROM @T@ WHERE @T@ MATCH 'one'",
        "unable to use function bm25 in the requested context",
    ),
    (
        "SELECT highlight(@T@, 0, '[', ']'), row_number() OVER (ORDER BY rowid) FROM @T@ WHERE @T@ MATCH 'one'",
        "unable to use function highlight in the requested context",
    ),
    (
        "SELECT rank FROM @T@ a JOIN @T@ b ON a.rowid = b.rowid WHERE a.@T@ MATCH 'one'",
        "ambiguous column name: rank",
    ),
    (
        "SELECT max(rank) FROM (SELECT 1 AS id, 5 AS rank) p JOIN @T@ ON @T@.rowid = p.id WHERE @T@ MATCH 'one'",
        "ambiguous column name: rank",
    ),
    (
        "SELECT d.id, highlight(@T@, 0, '[', ']') FROM docs d LEFT JOIN @T@ ON @T@.rowid = d.id AND d.id > 3",
        "no such cursor: 0",
    ),
    (
        "SELECT highlight(@T@, 0, '[') FROM @T@ WHERE @T@ MATCH 'one'",
        "wrong number of arguments to function highlight()",
    ),
    ("SELECT snippet(@T@, 1) FROM @T@", "wrong number of arguments to function snippet()"),
    (
        "SELECT snippet(@T@, 7, '[', ']', '~', 3) FROM @T@ WHERE @T@ MATCH 'one'",
        "column index out of range",
    ),
    ("SELECT rowid FROM @T@ a WHERE @T@ MATCH 'hello' ORDER BY bm25(a)", "no such column: a"),
    ("SELECT highlight(a, 0, '[', ']') FROM @T@ a WHERE @T@ MATCH 'hello'", "no such column: a"),
    ("SELECT rowid FROM @T@ a WHERE @T@ MATCH 'hello' ORDER BY bm25(@T@.@T@)", "no such column: @T@.@T@"),
    ("SELECT @T@.rank FROM @T@ a WHERE @T@ MATCH 'hello'", "no such column: @T@.rank"),
    ("SELECT rowid FROM @T@ a WHERE @T@ MATCH 'hello' ORDER BY @T@.rank", "no such column: @T@.rank"),
    (
        "SELECT a.rowid FROM @T@ a JOIN @T@ b ON a.rowid = b.rowid WHERE a.@T@ MATCH 'hello' ORDER BY bm25(@T@)",
        "ambiguous column name: @T@",
    ),
    ("SELECT rowid FROM @T@ WHERE @T@ MATCH 'hello' ORDER BY bm25(@T@) + nosuch", "no such column: nosuch"),
    ("SELECT id FROM docs ORDER BY bm25(docs)", "no such column: docs"),
    ("SELECT rowid FROM @T@ WHERE @T@ MATCH 'hello' ORDER BY @T@ MATCH 'one'", NO_MATCH),
];

/// Statements whose pattern is a parameter, with its values.
const BOUND: &[(&str, &[&str])] = &[
    (
        "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH ?1 ORDER BY 1",
        &["\"hello world\"", "one NOT two", "zzz", "cafe"],
    ),
    (
        "SELECT d.id, a.rowid FROM docs d LEFT JOIN @T@ a ON a.rowid = d.id AND @T@ MATCH ?1 ORDER BY 1",
        &["running", "zzz"],
    ),
    (
        "SELECT q.id, @T@.rowid FROM q JOIN @T@ ON @T@ MATCH q.term || ?1 ORDER BY 1, 2",
        &["", " OR open"],
    ),
    (
        "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ = ?1 ORDER BY 1",
        &["\"hello world\"", "one NOT two", "zzz"],
    ),
    (
        "SELECT d.id FROM docs d JOIN @T@(?) x ON x.rowid = d.id WHERE d.kind <> 'x' ORDER BY 1",
        &["hello", "run"],
    ),
];

/// Writes that take their rows from such a join, each followed by the reads
/// that show what it did. They run in order on one database.
const WRITES: &[(&str, &str)] = &[
    (
        "CREATE TABLE made AS SELECT d.id AS id FROM docs d JOIN f ON f.rowid = d.id WHERE f MATCH 'title:\"hello world\"'",
        "SELECT id FROM made ORDER BY 1",
    ),
    (
        "INSERT INTO made SELECT d.id + 100 FROM docs d LEFT JOIN f ON f.rowid = d.id AND f MATCH 'running' WHERE f.rowid IS NULL",
        "SELECT id FROM made ORDER BY 1",
    ),
    (
        "UPDATE docs SET kind = 'm' FROM f WHERE f.rowid = docs.id AND f MATCH '\"hello world\"'",
        "SELECT id, kind FROM docs ORDER BY 1",
    ),
    (
        "CREATE VIEW v AS SELECT d.id, d.title FROM docs d JOIN f ON f.rowid = d.id WHERE f MATCH 'cafe'",
        "SELECT * FROM v",
    ),
    (
        "CREATE TRIGGER t AFTER INSERT ON q BEGIN INSERT INTO made SELECT d.id + 1000 FROM docs d \
         JOIN f ON f.rowid = d.id WHERE f MATCH new.term; END",
        "SELECT count(*) FROM q",
    ),
    ("INSERT INTO q VALUES (9, 'running')", "SELECT id FROM made ORDER BY 1"),
    (
        "DELETE FROM made WHERE id IN (SELECT d.id FROM docs d JOIN f ON f.rowid = d.id WHERE f MATCH '\"hello world\"')",
        "SELECT id FROM made ORDER BY 1",
    ),
    (
        "DELETE FROM f WHERE rowid IN (SELECT d.id FROM docs d JOIN f ON f.rowid = d.id WHERE f MATCH 'running AND one')",
        "SELECT rowid FROM f ORDER BY 1",
    ),
    (
        "UPDATE f SET title = 'renamed' WHERE rowid IN (SELECT d.id FROM docs d JOIN f ON f.rowid = d.id WHERE f MATCH 'cafe')",
        "SELECT d.id FROM docs d JOIN f ON f.rowid = d.id WHERE f MATCH 'renamed'",
    ),
    // The same with the other two spellings.
    (
        "CREATE VIEW w AS SELECT rowid AS id, title FROM f('hello')",
        "SELECT * FROM w ORDER BY 1",
    ),
    (
        "CREATE TRIGGER u AFTER UPDATE OF term ON q BEGIN \
         INSERT INTO made SELECT rowid + 2000 FROM f(new.term); \
         DELETE FROM made WHERE id IN (SELECT rowid + 2000 FROM f WHERE f = 'one'); END",
        "SELECT count(*) FROM made",
    ),
    ("UPDATE q SET term = 'hello' WHERE id = 1", "SELECT id FROM made ORDER BY 1"),
    (
        "UPDATE docs SET kind = 'n' FROM f('hello') x WHERE x.rowid = docs.id",
        "SELECT id, kind FROM docs ORDER BY 1",
    ),
    (
        "UPDATE docs SET kind = 'o' FROM f WHERE f.rowid = docs.id AND f = 'plain'",
        "SELECT id, kind FROM docs ORDER BY 1",
    ),
    ("UPDATE f SET body = 'changed' WHERE f = 'renamed'", "SELECT rowid FROM f('changed')"),
    ("INSERT INTO made SELECT rowid + 3000 FROM f('changed')", "SELECT id FROM made ORDER BY 1"),
    ("DELETE FROM f WHERE f = 'changed'", "SELECT rowid, title FROM f ORDER BY 1"),
];

type Rows = Result<Vec<Vec<String>>, String>;

fn ours(rows: fsqlite_error::Result<Vec<Row>>) -> Rows {
    let tag = |value: &SqliteValue| match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(s) => format!("text:{s}"),
        SqliteValue::Blob(b) => format!("blob:{b:?}"),
    };
    rows.map(|rows| {
        rows.iter()
            .map(|row| row.values().iter().map(tag).collect())
            .collect()
    })
    .map_err(|error| error.to_string())
}

fn stock(conn: &rusqlite::Connection, sql: &str, params: &[&str]) -> Rows {
    use rusqlite::types::Value;
    let text = |error: rusqlite::Error| match error {
        rusqlite::Error::SqlInputError { msg, .. }
        | rusqlite::Error::SqliteFailure(_, Some(msg)) => msg,
        other => other.to_string(),
    };
    let mut statement = conn.prepare(sql).map_err(text)?;
    let width = statement.column_count();
    statement
        .query_map(rusqlite::params_from_iter(params), |row| {
            (0..width)
                .map(|index| {
                    Ok(match row.get::<_, Value>(index)? {
                        Value::Null => "NULL".to_owned(),
                        Value::Integer(n) => format!("int:{n}"),
                        Value::Real(f) => format!("real:{f}"),
                        Value::Text(s) => format!("text:{s}"),
                        Value::Blob(b) => format!("blob:{b:?}"),
                    })
                })
                .collect()
        })
        .map_err(text)?
        .collect::<Result<_, _>>()
        .map_err(text)
}

async fn prepared(conn: &Connection, sql: &str, params: &[SqliteValue]) -> Rows {
    match conn.prepare(sql).await {
        Ok(statement) => ours(statement.query_with_params(params).await),
        Err(error) => Err(error.to_string()),
    }
}

async fn compare(label: &str, frank: &Connection, reference: &rusqlite::Connection) -> Vec<String> {
    let mut diffs = Vec::new();
    for table in ["f", "g"] {
        for template in STATEMENTS {
            let sql = template.replace("@T@", table);
            let expected = stock(reference, &sql, &[]);
            assert!(expected.is_ok(), "stock refuses `{sql}`: {expected:?}");
            for (path, answer) in [
                ("ad hoc", ours(frank.query(&sql).await)),
                ("prepared", prepared(frank, &sql, &[]).await),
            ] {
                if answer != expected {
                    diffs.push(format!(
                        "[{label}, {path}] `{sql}`\n   fsqlite {answer:?}\n   stock   {expected:?}"
                    ));
                }
            }
        }
        for (template, values) in BOUND {
            let sql = template.replace("@T@", table);
            for value in *values {
                let expected = stock(reference, &sql, &[value]);
                assert!(expected.is_ok(), "stock refuses `{sql}` with {value}: {expected:?}");
                let params = [SqliteValue::Text((*value).into())];
                for (path, answer) in [
                    ("ad hoc", ours(frank.query_with_params(&sql, &params).await)),
                    ("prepared", prepared(frank, &sql, &params).await),
                ] {
                    if answer != expected {
                        diffs.push(format!(
                            "[{label}, {path}] `{sql}` with {value}\n   fsqlite {answer:?}\n   stock   {expected:?}"
                        ));
                    }
                }
            }
        }
        for (template, text) in REFUSED {
            let sql = template.replace("@T@", table);
            let text = text.replace("@T@", table);
            let expected = stock(reference, &sql, &[]);
            assert!(
                expected.as_ref().is_err_and(|error| error.contains(&text)),
                "stock on `{sql}`: {expected:?}"
            );
            for (path, answer) in [
                ("ad hoc", ours(frank.query(&sql).await)),
                ("prepared", prepared(frank, &sql, &[]).await),
            ] {
                if !answer.as_ref().is_err_and(|error| error.contains(&text)) {
                    diffs.push(format!(
                        "[{label}, {path}] `{sql}`\n   fsqlite {answer:?}\n   stock   {expected:?}"
                    ));
                }
            }
        }
    }
    diffs
}

fn check(diffs: &[String]) {
    assert!(
        diffs.is_empty(),
        "{} answers differ from SQLite's:\n{}",
        diffs.len(),
        diffs.join("\n")
    );
}

#[test]
fn match_in_a_join_answers_from_the_index_in_memory() {
    asupersync::test_utils::run_test(|| async {
        let frank = Connection::open(":memory:").await.unwrap();
        frank.execute_batch(SCHEMA).await.unwrap();
        let reference = rusqlite::Connection::open_in_memory().unwrap();
        reference.execute_batch(SCHEMA).unwrap();
        check(&compare("memory", &frank, &reference).await);
    });
}

#[test]
fn match_in_a_join_answers_from_the_index_in_a_file_and_after_reopening_it() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frank.db");
        let path = path.to_str().unwrap();
        let reference = rusqlite::Connection::open_in_memory().unwrap();
        reference.execute_batch(SCHEMA).unwrap();

        let frank = Connection::open(path).await.unwrap();
        frank.execute_batch(SCHEMA).await.unwrap();
        let mut diffs = compare("file", &frank, &reference).await;
        frank.close().await.unwrap();

        let frank = Connection::open(path).await.unwrap();
        diffs.extend(compare("reopened", &frank, &reference).await);
        frank.close().await.unwrap();
        check(&diffs);
    });
}

#[test]
fn writes_from_a_match_join_change_the_rows_sqlite_changes() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frank.db");
        let mut diffs = Vec::new();
        for target in [":memory:", path.to_str().unwrap()] {
            let frank = Connection::open(target).await.unwrap();
            frank.execute_batch(SCHEMA).await.unwrap();
            let reference = rusqlite::Connection::open_in_memory().unwrap();
            reference.execute_batch(SCHEMA).unwrap();
            for (write, read) in WRITES {
                reference
                    .execute_batch(write)
                    .unwrap_or_else(|error| panic!("stock refuses `{write}`: {error}"));
                let outcome = frank.execute(write).await.map_err(|error| error.to_string());
                let expected = stock(&reference, read, &[]);
                let answer = ours(frank.query(read).await);
                if outcome.is_err() || answer != expected {
                    diffs.push(format!(
                        "[{target}] `{write}` {outcome:?}\n   fsqlite {answer:?}\n   stock   {expected:?}"
                    ));
                }
            }
            frank.close().await.unwrap();
        }
        check(&diffs);
    });
}
