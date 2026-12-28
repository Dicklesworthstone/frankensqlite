#!/usr/bin/env python3
"""Shape breadth: everyday SQL shapes against stock sqlite3, at two table sizes (bd-w4pr1).

The scorecard (user_shape_scorecard.py) times a few large workloads. This script asks the other question: is
there an ordinary statement that is far slower than SQLite, or that slows down faster as tables grow? On
2026-12-24, 34 of 171 shapes cost over 50 times stock's instructions and 4 did not finish, while the scorecard's
worst row was at 2x.

Run it as it is and with each --bound spelling, which gives every constant to the statement as a parameter, the
way programs do: ?1, a plain ?, and :name. A shape can seek with a literal and scan with a parameter, and it can
seek with ?1 and read both tables of a join with a plain ?.

    scripts/build_stock_sqlite3.sh /path/to/stock354
    systemd-run --user --scope --quiet -p MemoryMax=12G -p MemorySwapMax=0 \\
        python3 -I scripts/shape_breadth.py --work /new/dir --out breadth.json --gate 1 \\
        stock=/path/to/stock354/sqlite3 fsq=target/release-perf/fsqlite

Both engines run live, on byte-identical databases that stock writes. The measure is user instructions
(perf stat) without the cost of opening the database and reading a first row, which has a shape of its own: "cold
start", the whole run of a shell. On the default WAL databases it repeats almost exactly, so shapes run in parallel
and one run each is enough. With --journal DELETE one fsqlite binary has differed from itself by up to three times on
a shape (2026-12-26), so repeat a row before calling it a change. The measure counts the work of every thread, so a
statement that wins by using more cores does not look like a win here; --wall N also times every shape N times, alone
and interleaved.

  ratio    fsq / stock instructions on the full-size tables. Stock answers some shapes in 15,000 instructions;
           fewer than 1,000 count as 1,000, in either engine.
  growth   log4(ratio at full size / ratio at a quarter of it). Zero means both engines scale alike; 1 means fsq
           reads the whole table where stock seeks. Fewer than 1,000,000 instructions count as 1,000,000 here, in
           either engine, so that a small statement does not look steep for a page more or less.

Check the script with stock as both arms: every ratio must be 1.00. On 2026-12-26 the largest error was 0.05%, and
0.21% with --bound numbered.

A shape fails when it times out, prints an error stock does not print, answers differently from stock, or is
over the gate's ratio or growth. Writes run inside BEGIN ... ROLLBACK; what they left in the table is read back
and compared before the rollback, in a run of its own. --baseline FILE (an earlier --out) also fails a shape whose
own instructions rose by more than 5%.

The reason column lists what PRAGMA fsqlite.fallback_events reports. An empty one does not prove that the
statement was compiled: some interpreter routes report nothing.

--work must not exist. Nothing is deleted: a run leaves up to 2 GB there, so name a disk with room and not a
tmpfs that other sessions share. Compare runs whose directories are on the same kind of file system: a page read
that misses the cache costs fsqlite other instructions on ext4 than on ZFS.
"""
import argparse
import concurrent.futures
import contextlib
import hashlib
import json
import math
import os
import platform
import queue
import re
import signal
import statistics
import subprocess
import sys
import time

# The busy timeout is for stock: a shell that opens the file while the last other one closes it gets "database is locked".
SESSION = "PRAGMA busy_timeout=5000;\nPRAGMA synchronous=NORMAL;\nPRAGMA secure_delete=0;\n"
# Runs before each shape. Stock's shell reads the schema for its first statement of any kind (460,000 instructions),
# fsqlite prepares for a table when it is first used (530,000): without this only the latter would count.
FIRST_READ = "SELECT id FROM cust WHERE id=0;\n"
TIMEOUT = 12  # stock's slowest shape takes about 0.3 s
# gate: (largest ratio, largest growth)
GATES = {1: (10.0, 0.25), 2: (3.0, 0.10), 3: (1.25, 0.05)}

# Full size is SCALE 4: 20,000 customers, 200,000 orders, 400,000 items. @n@ is n times the scale.
SETUP = """PRAGMA journal_mode=WAL;
CREATE TABLE cust(id INTEGER PRIMARY KEY, email TEXT UNIQUE, name TEXT, region TEXT, created TEXT);
CREATE TABLE ord(id INTEGER PRIMARY KEY, cust_id INTEGER, status TEXT, amount REAL, day INTEGER, note TEXT);
CREATE TABLE item(id INTEGER PRIMARY KEY, ord_id INTEGER, sku TEXT, qty INTEGER, price REAL);
CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT, n INTEGER) WITHOUT ROWID;
CREATE TABLE wr(a INTEGER, b INTEGER, c TEXT, PRIMARY KEY(a, b)) WITHOUT ROWID;
CREATE TABLE ev(id INTEGER PRIMARY KEY, j TEXT);
CREATE TABLE par(id INTEGER PRIMARY KEY, x INTEGER);
CREATE TABLE fkp(id INTEGER PRIMARY KEY, x INTEGER);
CREATE TABLE lg(id INTEGER PRIMARY KEY, what TEXT, n INTEGER);
CREATE TABLE trg(id INTEGER PRIMARY KEY, a INTEGER);
CREATE TRIGGER trg_ai AFTER INSERT ON trg BEGIN INSERT INTO lg(what, n) VALUES('ins', NEW.a); END;
CREATE TABLE fkc(id INTEGER PRIMARY KEY, p INTEGER REFERENCES fkp(id));
CREATE VIRTUAL TABLE ft USING fts5(title, body);
CREATE TABLE evt(id INTEGER PRIMARY KEY, ts DATETIME, sec INTEGER, kind INTEGER, note TEXT);
CREATE TABLE job(id INTEGER PRIMARY KEY, queue INTEGER, run_at INTEGER, done_at INTEGER, worker TEXT);
BEGIN;
INSERT INTO cust SELECT value, 'user'||((value*7919)%20011)||'@ex'||value||'.com', 'Name '||((value*31)%5003),
  CASE value%5 WHEN 0 THEN 'north' WHEN 1 THEN 'south' WHEN 2 THEN 'east' WHEN 3 THEN 'west' ELSE 'mid' END,
  date('2020-01-01', '+'||(value%2000)||' days') FROM generate_series(1,@5000@);
INSERT INTO ord SELECT value, (value*7919)%@5000@+1,
  CASE value%4 WHEN 0 THEN 'open' WHEN 1 THEN 'paid' WHEN 2 THEN 'sent' ELSE 'done' END,
  ((value*104729)%100000)/100.0, (value*13)%1000, 'note '||((value*17)%9973) FROM generate_series(1,@50000@);
INSERT INTO item SELECT value, (value*3571)%@50000@+1, 'sku-'||((value*71)%3001), value%7+1, ((value*31)%5000)/100.0
  FROM generate_series(1,@100000@);
INSERT INTO kv SELECT 'key-'||((value*48271)%1000003), 'value '||value, value FROM generate_series(1,@12500@);
INSERT INTO wr SELECT value/10, value%10, 'c'||value FROM generate_series(1,@12500@);
INSERT INTO ev SELECT value, json_object('type', 't'||(value%20), 'user', json_object('id', value%1000, 'tags',
  json_array('a'||(value%7), 'b'||(value%11))), 'n', value) FROM generate_series(1,@10000@);
INSERT INTO par SELECT value, value FROM generate_series(1,@2500@);
INSERT INTO fkp SELECT value, value FROM generate_series(1,@2500@);
INSERT INTO ft SELECT 'title w'||((value*7)%997), 'body w'||((value*31)%4999)||' w'||((value*17)%997)||' common w'||(value%53)
  FROM generate_series(1,@5000@);
INSERT INTO evt SELECT value, datetime('2026-01-01', '+'||(value*7)||' minutes'), value, value%5, 'note '||value
  FROM generate_series(1,@10000@);
INSERT INTO job SELECT value, value%4, (value*7919)%@10000@, CASE WHEN value%50 THEN value+60 END,
  CASE WHEN value%50 THEN 'w'||(value%7) END FROM generate_series(1,@10000@);
COMMIT;
CREATE INDEX ord_cust ON ord(cust_id);
CREATE INDEX ord_sd ON ord(status, day);
CREATE INDEX item_ord ON item(ord_id);
CREATE INDEX cust_region ON cust(region, name);
CREATE INDEX cust_email_nc ON cust(email COLLATE NOCASE);
CREATE INDEX evt_ts ON evt(ts);
CREATE INDEX evt_kind ON evt(kind, sec DESC);
CREATE INDEX job_open ON job(queue, run_at) WHERE done_at IS NULL;
CREATE INDEX job_done ON job(done_at);
ANALYZE;
PRAGMA wal_checkpoint(TRUNCATE);
"""

READS = {
    # correlated subqueries
    "csq count": "SELECT c.id, (SELECT count(*) FROM ord o WHERE o.cust_id=c.id) FROM cust c WHERE c.id<=1000;",
    "csq sum": "SELECT c.id, (SELECT sum(amount) FROM ord o WHERE o.cust_id=c.id) FROM cust c WHERE c.id<=1000;",
    "csq max": "SELECT c.id, (SELECT max(day) FROM ord o WHERE o.cust_id=c.id) FROM cust c WHERE c.id<=1000;",
    "csq count + filter": "SELECT c.id, (SELECT count(*) FROM ord o WHERE o.cust_id=c.id AND o.status='open') FROM cust c WHERE c.id<=1000;",
    "csq latest row": "SELECT c.id, (SELECT o.id FROM ord o WHERE o.cust_id=c.id ORDER BY o.day DESC, o.id LIMIT 1) FROM cust c WHERE c.id<=1000;",
    "csq limit 1": "SELECT c.id, (SELECT o.day FROM ord o WHERE o.cust_id=c.id LIMIT 1) FROM cust c WHERE c.id<=1000;",
    "csq parent name": "SELECT o.id, (SELECT c.name FROM cust c WHERE c.id=o.cust_id) FROM ord o WHERE o.id<=5000;",
    "csq in where": "SELECT count(*) FROM cust c WHERE c.id<=1000 AND (SELECT count(*) FROM ord o WHERE o.cust_id=c.id)>9;",
    "csq coalesce": "SELECT c.id, coalesce((SELECT sum(qty) FROM item i WHERE i.ord_id=c.id),0) FROM cust c WHERE c.id<=1000;",
    "csq in order by": "SELECT c.id FROM cust c WHERE c.id<=1000 ORDER BY (SELECT count(*) FROM ord o WHERE o.cust_id=c.id) DESC, c.id LIMIT 5;",
    "csq two per row": "SELECT c.id, (SELECT count(*) FROM ord o WHERE o.cust_id=c.id), (SELECT max(amount) FROM ord o WHERE o.cust_id=c.id) FROM cust c WHERE c.id<=500;",
    "above average": "SELECT count(*) FROM ord WHERE amount > (SELECT avg(amount) FROM ord);",
    "above own average": "SELECT count(*) FROM ord o WHERE o.id<=2000 AND amount > (SELECT avg(amount) FROM ord x WHERE x.cust_id=o.cust_id);",
    # EXISTS / IN
    "exists": "SELECT count(*) FROM cust c WHERE EXISTS (SELECT 1 FROM ord o WHERE o.cust_id=c.id);",
    "exists + filter": "SELECT count(*) FROM cust c WHERE EXISTS (SELECT 1 FROM ord o WHERE o.cust_id=c.id AND o.status='open' AND o.day>500);",
    "not exists": "SELECT count(*) FROM ord o WHERE o.id<=20000 AND NOT EXISTS (SELECT 1 FROM item i WHERE i.ord_id=o.id);",
    "exists with join": "SELECT count(*) FROM cust c WHERE c.id<=1000 AND EXISTS (SELECT 1 FROM ord o JOIN item i ON i.ord_id=o.id WHERE o.cust_id=c.id AND i.qty=7);",
    "exists selected": "SELECT c.id, EXISTS (SELECT 1 FROM ord o WHERE o.cust_id=c.id AND o.day<10) FROM cust c WHERE c.id<=1000;",
    "in subquery": "SELECT count(*) FROM ord WHERE cust_id IN (SELECT id FROM cust WHERE region='east');",
    "not in subquery": "SELECT count(*) FROM par WHERE id NOT IN (SELECT cust_id FROM ord WHERE day=5);",
    "in group subquery": "SELECT count(*) FROM cust WHERE id IN (SELECT cust_id FROM ord GROUP BY cust_id HAVING count(*)>9);",
    "in row-value subquery": "SELECT count(*) FROM cust WHERE (id, region) IN (SELECT cust_id, 'east' FROM ord WHERE id<=2000);",
    "in list pk": "SELECT sum(amount) FROM ord WHERE id IN (1,50,999,12345,15000,19999);",
    "in list index rows": "SELECT id, day FROM ord WHERE cust_id IN (5,50,500,1500) ORDER BY id;",
    "in correlated": "SELECT count(*) FROM cust c WHERE c.id<=1000 AND 'open' IN (SELECT status FROM ord o WHERE o.cust_id=c.id);",
    # joins
    "join 2": "SELECT count(*), sum(o.amount) FROM cust c JOIN ord o ON o.cust_id=c.id WHERE c.region='east';",
    "join covering": "SELECT count(*) FROM cust c JOIN ord o ON o.cust_id=c.id WHERE c.id<=1000;",
    "join rows": "SELECT c.name, o.amount FROM cust c JOIN ord o ON o.cust_id=c.id WHERE c.id<=1000;",
    "cross join on": "SELECT count(*) FROM cust c CROSS JOIN ord o ON o.cust_id=c.id WHERE c.id<=1000;",
    "cross join on rows": "SELECT c.name, o.amount FROM cust c CROSS JOIN ord o ON o.cust_id=c.id WHERE c.id<=1000;",
    "comma join": "SELECT count(*) FROM cust c, ord o WHERE o.cust_id=c.id AND c.id<=1000;",
    "join using": "SELECT count(*) FROM (SELECT id, cust_id FROM ord WHERE id<=5000) JOIN (SELECT id AS cust_id, name FROM cust) USING (cust_id);",
    "natural join": "SELECT count(*) FROM par NATURAL JOIN fkp;",
    "join 3": "SELECT count(*), sum(i.qty) FROM cust c JOIN ord o ON o.cust_id=c.id JOIN item i ON i.ord_id=o.id WHERE c.id<=1000;",
    "join 3 rows": "SELECT c.name, o.day, i.sku FROM cust c JOIN ord o ON o.cust_id=c.id JOIN item i ON i.ord_id=o.id WHERE c.id<=500;",
    "join + order + limit": "SELECT o.id, c.name FROM ord o JOIN cust c ON c.id=o.cust_id WHERE o.status='open' ORDER BY o.day DESC, o.id LIMIT 20;",
    "join + group": "SELECT c.region, count(*), sum(o.amount) FROM cust c JOIN ord o ON o.cust_id=c.id GROUP BY c.region;",
    "join + group + having": "SELECT c.id, count(*) n FROM cust c JOIN ord o ON o.cust_id=c.id WHERE o.status='paid' GROUP BY c.id HAVING n>5 ORDER BY n DESC, c.id LIMIT 10;",
    "left join": "SELECT count(*), count(o.id) FROM cust c LEFT JOIN ord o ON o.cust_id=c.id AND o.status='open';",
    "left join rows": "SELECT c.id, o.id FROM cust c LEFT JOIN ord o ON o.cust_id=c.id AND o.day<5 WHERE c.id<=2000;",
    "left join is null": "SELECT count(*) FROM ord o LEFT JOIN item i ON i.ord_id=o.id WHERE o.id<=20000 AND i.id IS NULL;",
    "left join group": "SELECT c.id, count(o.id) FROM cust c LEFT JOIN ord o ON o.cust_id=c.id WHERE c.id<=2000 GROUP BY c.id;",
    "left join 3": "SELECT count(*) FROM cust c LEFT JOIN ord o ON o.cust_id=c.id LEFT JOIN item i ON i.ord_id=o.id WHERE c.id<=1000;",
    "right join": "SELECT count(*) FROM ord o RIGHT JOIN cust c ON o.cust_id=c.id AND o.day<5;",
    "full join": "SELECT count(*) FROM par a FULL JOIN fkc b ON a.id=b.p;",
    "self join": "SELECT count(*) FROM ord a JOIN ord b ON b.cust_id=a.cust_id AND b.id>a.id WHERE a.id<=2000;",
    "join on expr": "SELECT count(*) FROM par p JOIN cust c ON c.id=p.x+1;",
    "join on text": "SELECT count(*) FROM cust a JOIN cust b ON b.email=a.email WHERE a.id<=5000;",
    "join on or": "SELECT count(*) FROM par p JOIN ord o ON o.id=p.id OR o.cust_id=p.id WHERE p.id<=200;",
    "join on range": "SELECT count(*) FROM par p JOIN ord o ON o.id BETWEEN p.id AND p.id+2 WHERE p.id<=2000;",
    "join derived agg": "SELECT c.name, t.n FROM cust c JOIN (SELECT cust_id, count(*) n FROM ord GROUP BY cust_id) t ON t.cust_id=c.id WHERE t.n>9 ORDER BY t.n DESC, c.id LIMIT 10;",
    "join view": "WITH v AS (SELECT id, cust_id, amount FROM ord WHERE status='open') SELECT count(*), sum(v.amount) FROM cust c JOIN v ON v.cust_id=c.id;",
    # grouping
    "group by low card": "SELECT status, count(*), sum(amount) FROM ord GROUP BY status;",
    "group by high card": "SELECT count(*) FROM (SELECT note, count(*) FROM ord GROUP BY note);",
    "group by two": "SELECT status, day, count(*) FROM ord GROUP BY status, day;",
    "group by expr": "SELECT day/30, count(*), avg(amount) FROM ord GROUP BY day/30;",
    "group by text expr": "SELECT substr(created,1,7) m, count(*) FROM cust GROUP BY m;",
    "group top n": "SELECT sku, sum(qty) q FROM item GROUP BY sku ORDER BY q DESC, sku LIMIT 10;",
    "group count distinct": "SELECT status, count(DISTINCT cust_id) FROM ord GROUP BY status;",
    "group filter clause": "SELECT cust_id%10, count(*) FILTER (WHERE status='open'), sum(CASE WHEN status='paid' THEN amount END) FROM ord GROUP BY 1;",
    "group by having": "SELECT cust_id, sum(amount) s FROM ord GROUP BY cust_id HAVING s>6000;",
    "many aggregates": "SELECT count(*), sum(amount), avg(amount), min(amount), max(amount), min(note), max(day) FROM ord;",
    "group avg rounded": "SELECT cust_id, round(avg(amount),2) FROM ord GROUP BY cust_id;",
    "group share": "SELECT day, 100.0*sum(status='paid')/count(*) FROM ord GROUP BY day;",
    "group range": "SELECT sku, max(qty)-min(qty), count(*)+1 FROM item GROUP BY sku;",
    "group coalesce + case": "SELECT day, coalesce(sum(cust_id),0), CASE WHEN count(*)>250 THEN 'busy' ELSE 'quiet' END FROM ord GROUP BY day;",
    "group key expr": "SELECT cust_id*10, count(*) FROM ord GROUP BY cust_id;",
    "group order desc": "SELECT cust_id, count(*) FROM ord GROUP BY cust_id ORDER BY cust_id DESC;",
    "group order by count": "SELECT cust_id, count(*) c FROM ord GROUP BY cust_id ORDER BY c DESC, cust_id LIMIT 20;",
    "group order by ordinal": "SELECT sku, sum(qty) FROM item GROUP BY 1 ORDER BY 2 DESC, sku LIMIT 20;",
    "group order by ratio": "SELECT day, count(*) FROM ord GROUP BY day ORDER BY sum(cust_id)*1.0/count(*) DESC, day LIMIT 10;",
    "group having expr": "SELECT cust_id, count(*) FROM ord GROUP BY cust_id HAVING sum(day)>count(*)*400;",
    "agg expr whole table": "SELECT round(avg(amount),2), max(amount)-min(amount), count(*)*2 FROM ord;",
    "group_concat": "SELECT status, length(group_concat(id)) FROM ord WHERE id<=20000 GROUP BY status;",
    # filters, order, paging
    "filter unindexed": "SELECT count(*) FROM ord WHERE amount BETWEEN 100 AND 200 AND note LIKE 'note 1%';",
    "covering count": "SELECT count(*) FROM ord WHERE status='paid' AND day<700;",
    "case scan": "SELECT sum(CASE WHEN status='open' THEN amount WHEN day>500 THEN 1 ELSE coalesce(NULL, day) END) FROM ord;",
    "or two indexes": "SELECT count(*) FROM ord WHERE cust_id=5 OR (status='open' AND day=7);",
    "or two indexes rows": "SELECT id, day FROM ord WHERE cust_id=5 OR (status='open' AND day=7) ORDER BY id;",
    "like nocase scan": "SELECT count(*) FROM cust WHERE name LIKE '%me 12%';",
    "like prefix nocase index": "SELECT id FROM cust WHERE email LIKE 'user1999%' ORDER BY id;",
    "is null": "SELECT count(*) FROM ord WHERE note IS NOT NULL AND amount IS NOT NULL;",
    "not equal": "SELECT count(*) FROM ord WHERE status<>'open';",
    "order by index limit": "SELECT id, day FROM ord WHERE status='open' ORDER BY day DESC LIMIT 50;",
    "order by unindexed limit": "SELECT id, amount FROM ord ORDER BY amount DESC, id LIMIT 50;",
    "order by unindexed all": "SELECT id, amount FROM ord WHERE id<=50000 ORDER BY amount, id;",
    "order by text": "SELECT id, name FROM cust ORDER BY name, id;",
    "offset paging": "SELECT id FROM ord ORDER BY id LIMIT 50 OFFSET 40000;",
    "keyset paging": "SELECT id, day FROM ord WHERE status='open' AND (day, id) > (500, 100) ORDER BY day, id LIMIT 50;",
    "distinct col": "SELECT DISTINCT status FROM ord;",
    "distinct two": "SELECT count(*) FROM (SELECT DISTINCT status, day FROM ord);",
    "select range rows": "SELECT * FROM ord WHERE id BETWEEN 1000 AND 21000;",
    "expression select": "SELECT id, amount*1.2+3, upper(status), length(note) FROM ord WHERE id<=20000;",
    # WITHOUT ROWID
    "worowid key row": "SELECT v FROM kv WHERE k='key-48271';",
    "worowid key count": "SELECT count(*) FROM kv WHERE k='key-48271';",
    "worowid prefix": "SELECT count(*) FROM kv WHERE k GLOB 'key-12*';",
    "worowid range": "SELECT k, n FROM kv WHERE k >= 'key-5' ORDER BY k LIMIT 50;",
    "worowid key prefix": "SELECT b, c FROM wr WHERE a=700;",
    # set operations, CTEs, windows
    "union all": "SELECT count(*) FROM (SELECT id FROM ord WHERE day<100 UNION ALL SELECT id FROM cust);",
    "union all rows": "SELECT id, 'o' FROM ord WHERE day<20 UNION ALL SELECT id, 'c' FROM cust WHERE id<2000;",
    "union order limit": "SELECT id, day d FROM ord WHERE status='open' UNION SELECT id, id FROM par ORDER BY d DESC, id LIMIT 10;",
    "intersect": "SELECT count(*) FROM (SELECT cust_id FROM ord WHERE status='open' INTERSECT SELECT id FROM cust WHERE region='east');",
    "cte once": "WITH t AS (SELECT cust_id, sum(amount) s FROM ord GROUP BY cust_id) SELECT count(*), max(s) FROM t WHERE s>4000;",
    "cte twice": "WITH t AS (SELECT cust_id, sum(amount) s FROM ord GROUP BY cust_id) SELECT count(*) FROM t WHERE s>(SELECT avg(s) FROM t);",
    "cte chain": "WITH a AS (SELECT * FROM ord WHERE status='open'), b AS (SELECT cust_id, count(*) n FROM a GROUP BY cust_id) SELECT n, count(*) FROM b GROUP BY n;",
    "recursive series": "WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM s WHERE n<20000) SELECT sum(n) FROM s;",
    "recursive tree": "WITH RECURSIVE t(id,d) AS (SELECT 1,0 UNION ALL SELECT p.id, t.d+1 FROM t JOIN par p ON p.id IN (t.id*2, t.id*2+1) WHERE p.id<=2000) SELECT count(*), max(d) FROM t;",
    "window latest per group": "SELECT count(*), sum(id) FROM (SELECT id, row_number() OVER (PARTITION BY cust_id ORDER BY day DESC, id) rn FROM ord) WHERE rn=1;",
    "window rank": "SELECT count(*) FROM (SELECT rank() OVER (ORDER BY amount) r FROM ord WHERE id<=50000) WHERE r<100;",
    "window running total": "SELECT id, sum(amount) OVER (ORDER BY id) FROM ord WHERE id<=20000;",
    "window share of total": "SELECT id, amount/sum(amount) OVER (PARTITION BY status) FROM ord WHERE id<=20000;",
    "window over group": "SELECT day, sum(count(*)) OVER (ORDER BY day) FROM ord GROUP BY day;",
    # functions, JSON, full text, catalog
    "date math": "SELECT count(*) FROM cust WHERE julianday('2024-01-01')-julianday(created) < 365;",
    "strftime group": "SELECT strftime('%Y', created) y, count(*) FROM cust GROUP BY y;",
    "string concat": "SELECT sum(length(name||' <'||email||'>')) FROM cust;",
    "substr": "SELECT sum(length(substr(note,3,4))) FROM ord;",
    "instr replace trim": "SELECT sum(instr(note,'7')), sum(length(replace(note,' ','')))  FROM ord;",
    "cast round abs": "SELECT sum(CAST(amount AS INTEGER)), sum(round(amount,1)), sum(abs(amount-500)) FROM ord;",
    "json arrow filter": "SELECT count(*) FROM ev WHERE j->>'$.type'='t3';",
    "json_extract many": "SELECT sum(json_extract(j,'$.n')+json_extract(j,'$.user.id')) FROM ev;",
    "json_each": "SELECT count(*) FROM ev, json_each(ev.j,'$.user.tags') e WHERE ev.id<=10000;",
    "json_object rows": "SELECT json_object('id',id,'s',status,'a',amount) FROM ord WHERE id<=10000;",
    "json_group_array": "SELECT length(json_group_array(id)) FROM ord WHERE id<=20000;",
    "fts match": "SELECT count(*) FROM ft WHERE ft MATCH 'common';",
    "fts rank": "SELECT rowid FROM ft WHERE ft MATCH 'w5 OR w7' ORDER BY rank, rowid LIMIT 10;",
    "fts snippet": "SELECT snippet(ft,1,'[',']','..',5) FROM ft WHERE ft MATCH 'w4998';",
    "values list": "SELECT count(*) FROM (VALUES (1,2),(3,4),(5,6));",
    "pragma table_info": "SELECT count(*) FROM pragma_table_info('ord');",
    "sqlite_master": "SELECT count(*), sum(length(sql)) FROM sqlite_master;",
    # many short statements
    # a range of keys and one more term
    "key range + term": "SELECT count(*), sum(amount) FROM ord WHERE id BETWEEN 1000 AND 3000 AND note<>'x';",
    "page back by key": "SELECT id, amount FROM ord WHERE id<150000 AND note<>'x' ORDER BY id DESC LIMIT 20;",
    "index + key bound": "SELECT id, day FROM ord WHERE cust_id=5 AND id>25000 ORDER BY id LIMIT 20;",
    "2000 selects by rowid": "".join(f"SELECT amount FROM ord WHERE id={i * 23 + 1};\n" for i in range(2000)),
    "2000 selects by index": "".join(f"SELECT id FROM ord WHERE cust_id={i * 2 + 1} AND day<3;\n" for i in range(2000)),
    "2000 selects by text key": "".join(f"SELECT n FROM kv WHERE k='key-{i * 48271 % 1000003}';\n" for i in range(1, 2001)),
    "500 one-off joins": "".join(f"SELECT o.id, c.name FROM ord o JOIN cust c ON c.id=o.cust_id WHERE o.id={i * 97 + 1};\n" for i in range(500)),
    "500 one-off sums": "".join(f"SELECT count(*), sum(amount) FROM ord WHERE cust_id IN ({i + 1},{i * 3 + 700},{i + 4000});\n" for i in range(500)),
    # Below: shapes in which a cliff or a fault was found by hand while no shape above showed it.
    # bounds computed from the clock or from a text
    "clock range narrow": "SELECT count(*), sum(sec) FROM evt WHERE ts BETWEEN datetime('2026-01-20','-3 hours') AND '2026-01-20';",
    "clock range wide": "SELECT kind, count(*) FROM evt WHERE ts >= datetime('2026-01-20','-10 days') GROUP BY kind;",
    "clock range newest": "SELECT id, note FROM evt WHERE ts >= datetime('2026-01-20','-1 day') ORDER BY ts LIMIT 50;",
    "clock range join": "SELECT count(*), max(c.name) FROM evt e JOIN cust c ON c.id=e.id WHERE e.ts BETWEEN datetime('2026-01-10','-3 hours') AND '2026-01-10';",
    "date filter unindexed": "SELECT count(*) FROM cust WHERE created >= date('2023-01-01','-30 days');",
    "cast key": "SELECT id, day FROM ord WHERE cust_id=CAST('55' AS INTEGER) ORDER BY id;",
    # columns that are nearly all, or nearly never, NULL
    "open jobs first": "SELECT id, run_at FROM job WHERE done_at IS NULL AND queue=2 ORDER BY run_at LIMIT 10;",
    "open jobs count": "SELECT count(*) FROM job WHERE done_at IS NULL AND queue=2;",
    "null count": "SELECT count(*) FROM job WHERE done_at IS NULL;",
    "null rows": "SELECT id, queue FROM job WHERE done_at IS NULL ORDER BY id;",
    # a descending key
    "descending key newest": "SELECT id, sec FROM evt WHERE kind=3 AND sec<5000 ORDER BY sec DESC LIMIT 20;",
    "descending key count": "SELECT count(*) FROM evt WHERE kind=3 AND sec BETWEEN 1000 AND 1500;",
    "csq on descending key": "SELECT c.id, (SELECT max(sec) FROM evt e WHERE e.kind=c.id%5 AND e.sec<c.id) FROM cust c WHERE c.id<=1000;",
    # terms the index answers, or not, beside those it is searched by
    "index entry term": "SELECT count(*), sum(amount) FROM ord WHERE status='open' AND day%16=0;",
    "in list + key bound": "SELECT id, day FROM ord WHERE cust_id IN (5,50,500) AND id>25000 ORDER BY id LIMIT 20;",
    "two ranges": "SELECT count(*), sum(amount) FROM ord WHERE cust_id BETWEEN 1000 AND 2000 AND id BETWEEN 10000 AND 20000;",
    "range half the table": "SELECT count(*), sum(amount) FROM ord WHERE cust_id>2500;",
    "range + order by key": "SELECT id, day FROM ord WHERE cust_id>2500 ORDER BY id LIMIT 20;",
    # an index that ignores case
    "nocase key": "SELECT id, name FROM cust WHERE email COLLATE NOCASE = 'USER7919@EX1.COM';",
    "nocase in list": "SELECT id, name FROM cust WHERE email COLLATE NOCASE IN ('USER7919@EX1.COM','USER15838@EX2.COM');",
    "nocase range": "SELECT count(*) FROM cust WHERE email COLLATE NOCASE >= 'USER19' AND email COLLATE NOCASE < 'user2';",
    # nested, sorted and deduplicated by several numbers, joined by several columns
    "nested csq": "SELECT c.id, (SELECT count(*) FROM ord o WHERE o.cust_id=c.id AND EXISTS (SELECT 1 FROM item i WHERE i.ord_id=o.id AND i.qty=7)) FROM cust c WHERE c.id<=500;",
    "order by two numbers": "SELECT id FROM ord WHERE id<=50000 ORDER BY day, cust_id, id;",
    "group by two numbers": "SELECT cust_id%100, day%10, count(*) FROM ord GROUP BY cust_id%100, day%10;",
    "distinct limit": "SELECT DISTINCT cust_id FROM ord WHERE day<300 ORDER BY cust_id LIMIT 20;",
    "distinct over join": "SELECT DISTINCT c.region FROM cust c JOIN ord o ON o.cust_id=c.id WHERE o.day<50;",
    "join on two columns": "SELECT count(*) FROM ord a JOIN ord b ON b.status=a.status AND b.day=a.day WHERE a.id<=200;",
    "random sample": "SELECT count(*) FROM (SELECT id FROM cust ORDER BY random() LIMIT 5);",
    # a database larger than the page cache
    "small cache scan": "PRAGMA cache_size=20;\nSELECT count(*), sum(amount) FROM ord;",
    "small cache lookups": "PRAGMA cache_size=20;\nSELECT count(*), max(c.name) FROM ord o JOIN cust c ON c.id=o.cust_id WHERE o.id<=5000;",
}

ORD = "SELECT count(*), sum(id%997*day), sum(id%991*CAST(amount*10 AS INTEGER)), sum(id%983*length(status)) FROM ord;"
CUST = "SELECT count(*), sum(id%997*length(name)), min(name), max(name) FROM cust;"
ITEM = "SELECT count(*), sum(id%997*ord_id) FROM item;"
KV = "SELECT count(*), sum(n), sum(length(v)), min(k), max(k) FROM kv;"
WR = "SELECT count(*), sum(a%997*b), sum(length(c)) FROM wr;"
PAR = "SELECT count(*), sum(id%997*x) FROM par;"
EVT = "SELECT count(*), sum(id%997*kind), sum(id%991*sec), sum(id%983*length(note)), max(ts) FROM evt;\nSELECT count(*), sum(id%997*kind), sum(id%991*sec) FROM evt INDEXED BY evt_kind WHERE kind>=0;"
JOB = "SELECT count(*), sum(id%997*queue), sum(done_at), group_concat(CASE worker WHEN 'me' THEN id END) FROM job;\nSELECT count(*), sum(run_at) FROM job WHERE done_at IS NULL;"
# name: (statement, query over what it left behind)
WRITES = {
    "insert select": ("INSERT INTO par SELECT id+20000, day FROM ord WHERE id<=20000;", PAR),
    "insert values 1k": ("".join(f"INSERT INTO par VALUES({30000 + i},{i});\n" for i in range(1000)), PAR),
    "insert multi-row": ("INSERT INTO par VALUES " + ",".join(f"({40000 + i},{i})" for i in range(1000)) + ";", PAR),
    "insert returning": ("INSERT INTO par SELECT id+20000, day FROM ord WHERE id<=2000 RETURNING id;", PAR),
    "insert or ignore": ("INSERT OR IGNORE INTO cust SELECT id, email, name, region, created FROM cust;", CUST),
    "insert or replace": ("INSERT OR REPLACE INTO cust SELECT id, email, 'x', region, created FROM cust WHERE id<=2000;", CUST),
    "insert random text key": ("INSERT INTO kv SELECT 'z'||((id*48271)%1000003), 'v', id FROM ord WHERE id<=20000;", KV),
    "upsert": ("INSERT INTO kv SELECT k, 'n', 1 FROM kv WHERE n<=5000 ON CONFLICT(k) DO UPDATE SET n=n+excluded.n;", KV),
    "upsert pk int": ("INSERT INTO par SELECT id, 5 FROM par WHERE id<=2500 ON CONFLICT(id) DO UPDATE SET x=excluded.x;", PAR),
    "update by range": ("UPDATE ord SET amount=amount+1 WHERE id<=20000;", ORD),
    "update by index": ("UPDATE ord SET amount=amount+1 WHERE cust_id<=1000;", ORD),
    "update in list": ("UPDATE ord SET amount=amount+1 WHERE cust_id IN (5,50,500,1500);", ORD),
    "update two-column index": ("UPDATE ord SET amount=0 WHERE status='open' AND day=7;", ORD),
    "update indexed col": ("UPDATE ord SET day=day+1 WHERE id<=20000;", ORD),
    "update case": ("UPDATE ord SET status=CASE status WHEN 'open' THEN 'paid' ELSE status END WHERE id<=20000;", ORD),
    "update from": ("UPDATE ord SET amount=amount+c.id FROM cust c WHERE c.id=ord.cust_id AND ord.id<=10000;", ORD),
    "update set subquery": ("UPDATE cust SET name=(SELECT count(*) FROM ord o WHERE o.cust_id=cust.id) WHERE id<=1000;", CUST),
    "update in subquery": ("UPDATE ord SET amount=0 WHERE cust_id IN (SELECT id FROM cust WHERE region='east' AND id<=2000);", ORD),
    "update by key range + term": ("UPDATE ord SET amount=amount+1 WHERE id BETWEEN 1000 AND 1100 AND note<>'x';", ORD),
    "update by index range": ("UPDATE ord SET amount=amount+1 WHERE status='open' AND day BETWEEN 100 AND 102;", ORD),
    "update by unique text": ("UPDATE cust SET name='x' WHERE email='user7919@ex1.com';", CUST),
    "update worowid key": ("UPDATE kv SET n=n+1 WHERE k='key-48271';", KV),
    "2000 updates by key": ("".join(f"UPDATE ord SET amount=amount+1 WHERE id={i * 23 + 1};\n" for i in range(2000)), ORD),
    "delete by range": ("DELETE FROM ord WHERE id<=20000;", ORD),
    "delete by index": ("DELETE FROM ord WHERE cust_id<=1000;", ORD),
    "delete by day": ("DELETE FROM ord WHERE status='open' AND day BETWEEN 100 AND 250;", ORD),
    "delete by small index range": ("DELETE FROM ord WHERE cust_id<=3;", ORD),
    "delete or two indexes": ("DELETE FROM ord WHERE cust_id=5 OR (status='open' AND day=7);", ORD),
    "delete is null": ("DELETE FROM ord WHERE cust_id IS NULL;", ORD),
    "delete in subquery": ("DELETE FROM item WHERE ord_id IN (SELECT id FROM ord WHERE cust_id<=500);", ITEM),
    "delete in row-value subquery": ("DELETE FROM item WHERE id<=20000 AND (ord_id, id) IN (SELECT ord_id, id FROM item WHERE id<=1000);", ITEM),
    "delete not exists": ("DELETE FROM item WHERE id<=20000 AND NOT EXISTS (SELECT 1 FROM ord o WHERE o.id=item.ord_id AND o.status='open');", ITEM),
    "delete worowid key": ("DELETE FROM wr WHERE a=700 AND b=3;", WR),
    "delete all": ("DELETE FROM par;", PAR),
    "delete all fk parent": ("DELETE FROM fkp;", "SELECT count(*) FROM fkp;"),
    "trigger insert": ("INSERT INTO trg SELECT id, id%10 FROM par WHERE id<=2500;", "SELECT count(*), sum(id*n) FROM lg;"),
    "create index": ("CREATE INDEX zz ON ord(amount);", "SELECT count(*), sum(id) FROM ord INDEXED BY zz WHERE amount<50;"),
    "create table as": ("CREATE TABLE zz AS SELECT * FROM ord WHERE id<=50000;", "SELECT count(*), sum(id%997*day) FROM zz;"),
    "temp table": ("CREATE TEMP TABLE zt(a,b); INSERT INTO zt SELECT id, day FROM ord WHERE id<=20000;", "SELECT count(*), sum(a%997*b) FROM zt;"),
    "1000 savepoints": ("".join(f"SAVEPOINT s;\nINSERT INTO par VALUES({50000 + i},{i});\nRELEASE s;\n" for i in range(1000)), PAR),
    "drop column": ("ALTER TABLE cust DROP COLUMN created;", CUST),
    "fts insert": ("INSERT INTO ft SELECT 't'||id, 'fresh w'||id FROM par WHERE id<=2000;", "SELECT count(*) FROM ft WHERE ft MATCH 'fresh';"),
    "fts insert one": ("INSERT INTO ft VALUES('one', 'solitary row');", "SELECT rowid FROM ft WHERE ft MATCH 'solitary';"),
    "json_set update": ("UPDATE ev SET j=json_set(j,'$.n',0) WHERE id<=5000;", "SELECT count(*), sum(length(j)) FROM ev;"),
    # Below, as in READS: shapes in which a cliff or a fault was found by hand.
    # many rows of a table whose indexes have the keys in another order than the rows
    "delete beside indexes": ("DELETE FROM evt WHERE sec+0<=5000;", EVT),
    "delete older than": ("DELETE FROM evt WHERE ts < datetime('2026-01-20','-5 days');", EVT),
    "update key of index": ("UPDATE evt SET kind=kind+10 WHERE sec+0<=5000;", EVT),
    "update to clock": ("UPDATE evt SET note=datetime('2026-01-01','+1 hour') WHERE id<=5000;", EVT),
    # rows found by an ordered, a limited or a correlated subquery
    "claim a job": ("UPDATE job SET worker='me' WHERE id=(SELECT id FROM job WHERE done_at IS NULL AND queue=2 AND worker IS NULL ORDER BY run_at LIMIT 1) RETURNING id;", JOB),
    "claim 20 jobs": ("UPDATE job SET worker='me' WHERE id IN (SELECT id FROM job WHERE done_at IS NULL AND queue=2 ORDER BY run_at LIMIT 20);", JOB),
    "finish a job": ("UPDATE job SET done_at=99 WHERE id=150;", JOB),
    "trim oldest": ("DELETE FROM evt WHERE id IN (SELECT id FROM evt ORDER BY sec LIMIT 1000);", EVT),
    "delete exists": ("DELETE FROM ord WHERE id<=20000 AND EXISTS (SELECT 1 FROM cust c WHERE c.id=ord.cust_id AND c.region='east');", ORD),
    "update set latest": ("UPDATE cust SET name=(SELECT o.note FROM ord o WHERE o.cust_id=cust.id ORDER BY o.day DESC, o.id LIMIT 1) WHERE id<=1000;", CUST),
    # inserts into a table with indexes, and from more than one table
    "insert select indexed": ("INSERT INTO ord SELECT id+1000000, ord_id%5000, 'new', price, qty, sku FROM item WHERE id<=10000;", ORD),
    "insert values indexed": ("".join(f"INSERT INTO ord VALUES({900000 + i},{i * 7 % 5000 + 1},'new',{i}.5,{i % 1000},'n{i}');\n" for i in range(1000)), ORD),
    "insert from join": ("INSERT INTO par SELECT o.id+100000, c.id FROM ord o JOIN cust c ON c.id=o.cust_id WHERE o.id<=5000;", PAR),
    "insert from group": ("INSERT INTO par SELECT cust_id+100000, count(*) FROM ord GROUP BY cust_id;", PAR),
}
# The whole run of a shell counts, from its start to its end.
COLD = {"cold start": "SELECT name FROM cust WHERE id=5;"}
# Cannot run inside a transaction: each gets a database of its own.
ALONE = {
    "vacuum": ("VACUUM;", ORD),
    "500 autocommit inserts": ("".join(f"INSERT INTO par VALUES({60000 + i},{i});\n" for i in range(500)), PAR),
    "100 small transactions": ("".join(f"BEGIN;\nINSERT INTO par VALUES({70000 + i},{i});\nUPDATE ord SET amount=amount+1 WHERE id={i + 1};\nCOMMIT;\n" for i in range(100)), PAR),
}


CONSTANT = re.compile(r"'(?:[^']|'')*'|(?<![\w.])(?<!BY )\d+(?:\.\d+)?(?![\w.])(?<!SELECT 1)")


SPELLINGS = {"numbered": "?{}", "anonymous": "?", "named": ":p{}"}
IDLE = "SELECT 1;"


def bind(statement, spelling):
    """The lines that give the parameters their values, a statement that does nothing but have the shell bind as many,
    and the statement with each constant bound, as programs write it.

    None if it has no constant, if it is a script of several statements, or if it is DDL. Equal constants share one
    parameter, so that an expression in SELECT and in GROUP BY stays the same expression; a plain ? cannot be shared,
    so each constant gets its own. `BY 1` names a column, and nobody binds the 1 of EXISTS (SELECT 1 ...).
    """
    if statement.count(";") != 1 or statement.split()[0] not in ("SELECT", "WITH", "INSERT", "UPDATE", "DELETE"):
        return None
    constants = []

    def parameter(match):
        if spelling == "anonymous" or match[0] not in constants:
            constants.append(match[0])
        return SPELLINGS[spelling].format(constants.index(match[0]) + 1)

    bound = CONSTANT.sub(parameter, statement)
    if not constants:
        return None
    # The shell looks a plain ? up by its position, as ?1, ?2 and so on.
    key = SPELLINGS["named" if spelling == "named" else "numbered"]
    values = ",".join(f"('{key.format(number)}',{constant})" for number, constant in enumerate(constants, 1))
    before = f".parameter init\nINSERT INTO temp.sqlite_parameters(key, value) VALUES{values};\n"
    # The shell looks up all the parameters up to the one the statement names.
    return before, f"SELECT ?{len(constants)};", bound


def sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        while chunk := fh.read(1 << 20):
            digest.update(chunk)
    return digest.hexdigest()


def first_line(path):
    try:
        with open(path) as fh:
            return fh.readline().strip()
    except OSError:
        return "unknown"


def shell(cli, db, script, count_to=None):
    """Run one script. Returns (user instructions or None, output, errors, seconds); output is None on a timeout."""
    command = [cli, db]
    if count_to:
        command = ["perf", "stat", "-x,", "-e", "instructions:u", "-o", count_to, "--"] + command
    start = time.perf_counter()
    child = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True)
    try:
        out, err = child.communicate((SESSION + script + "\n").encode(), timeout=TIMEOUT)
    except subprocess.TimeoutExpired:
        os.killpg(child.pid, signal.SIGKILL)  # perf and the shell under it: this child's own session
        child.communicate()
        return None, None, b"timeout", TIMEOUT
    seconds = time.perf_counter() - start
    count = None
    if count_to:
        with open(count_to) as fh:
            for line in fh:
                field = line.split(",")
                if len(field) > 2 and "instructions" in field[2] and field[0].isdigit():
                    count = int(field[0])
    return count, out, err, seconds


class Size:
    """One table size: the databases of both engines, and what a run costs before its statement does anything. That is
    opening the file, a first read, and with --bound setting the statement's parameters: each of the `idles` is such
    a run."""

    def __init__(self, work, scale, arms, idles, readers, journal="WAL"):
        self.work, self.arms = os.path.join(work, f"scale{scale}"), arms
        os.makedirs(self.work)
        self.base = os.path.join(self.work, "base.db")
        setup = re.sub(r"@(\d+)@", lambda m: str(int(m[1]) * scale), SETUP).replace("journal_mode=WAL", f"journal_mode={journal}")
        _, out, err, _ = shell(arms["stock"], self.base, setup)
        if out is None or err:
            sys.exit(f"stock could not build the test database: {err.decode(errors='replace')[:400]}")
        self.free = {"read": queue.Queue(), "write": queue.Queue()}
        for kind, copies in ("read", readers), ("write", 1):
            for number in range(copies):
                db = {arm: self.copy(f"{kind}{number}-{arm}") for arm in arms}
                self.free[kind].put(db)
                for arm in list(arms) * 2:
                    shell(arms[arm], db[arm], IDLE)  # The first opens may create an engine's own side files.
        opened = lambda arm, idle: self.count(arm, db[arm], script("read", "", idle), f"open-{arm}")[0]
        self.open = {arm: opened(arm, IDLE) for arm in arms}
        self.idle = {(arm, idle): opened(arm, idle) for arm in arms for idle in idles}

    @contextlib.contextmanager
    def databases(self, kind, name):
        """A database for each engine that no other run has open: the last connection to close a file empties its WAL,
        which costs stock 9,000 instructions, more than some of the statements."""
        if kind == "alone":
            yield {arm: self.copy(f"{name}-{arm}") for arm in self.arms}
            return
        free = self.free["write" if kind == "write" else "read"]
        db = free.get()
        try:
            yield db
        finally:
            free.put(db)

    def copy(self, name):
        # All names are equally long: opening a longer path has cost stock up to 1,700 instructions more.
        path = os.path.join(self.work, f"{name:-<16}.db")
        subprocess.run(["cp", "--reflink=auto", self.base, path], check=True)
        return path

    def count(self, arm, db, script, tag):
        return shell(self.arms[arm], db, script, os.path.join(self.work, tag + ".perf"))

    def measure(self, kind, index, before, idle, statement, check):
        """Instructions per engine, whether the answers match, and the error text of the engine under test."""
        got, answers, errors = {}, {}, {}
        wrap = lambda sql: script(kind, before, sql)
        with self.databases(kind, f"{kind}{index}") as db:
            for arm in self.arms:
                count, out, err, _ = self.count(arm, db[arm], wrap(statement), f"{kind}{index}-{arm}")
                got[arm] = None if count is None else count - (0 if kind == "cold" else self.idle[arm, before + idle])
                if check and out is not None:
                    # What a write left behind; on its own database the write has already happened.
                    _, after, after_err, _ = shell(self.arms[arm], db[arm], check if kind == "alone" else wrap(statement + "\n" + check))
                    out, err = (None, after_err) if after is None else (out + after, err + after_err)
                answers[arm], errors[arm] = out, err
        same, note = compare(answers, errors, ordered="ORDER BY" in statement.upper())
        return got, same, note

    def reasons(self, kind, index, before, statement):
        body = script(kind, before, statement)
        with self.databases(kind, f"why{index}") as db:
            _, out, _, _ = shell(self.arms["fsq"], db["fsq"], f"PRAGMA fsqlite.fallback_capture=ON;\n{body}\nSELECT '@@';\nPRAGMA fsqlite.fallback_events;")
        events = (out or b"").decode(errors="replace").split("@@")[-1]
        return sorted({line.split("|")[5] for line in events.splitlines() if line.count("|") >= 8})


def script(kind, before, sql):
    """The parameters are set before the transaction, which would take them back."""
    if kind == "cold":
        return sql
    return FIRST_READ + before + (f"BEGIN;\n{sql}\nROLLBACK;" if kind == "write" else sql)


def compare(answers, errors, ordered):
    """Whether both engines said the same, and what differs. Row order counts only when the statement asks for one."""
    if answers["fsq"] is None or answers["stock"] is None:
        return False, "no answer"
    if bool(errors["fsq"]) != bool(errors["stock"]):
        failed = "fsq" if errors["fsq"] else "stock"
        return False, f"only {failed} fails: " + errors[failed].decode(errors="replace").strip()[:200]
    ours, theirs = (answers[arm].decode(errors="replace").splitlines() for arm in ("fsq", "stock"))
    if ours == theirs:
        return True, ""
    if not ordered and sorted(ours) == sorted(theirs):
        return True, "same rows, other order"
    at = next((i for i, (a, b) in enumerate(zip(ours, theirs)) if a != b), min(len(ours), len(theirs)))
    line = lambda rows: rows[at][:80] if at < len(rows) else "(no row)"
    return False, f"{len(ours)} rows against {len(theirs)}; line {at + 1}: {line(ours)!r} against {line(theirs)!r}"


def ratio(got, floor):
    if got["fsq"] is None or got["stock"] is None:
        return None
    return max(got["fsq"], floor) / max(got["stock"], floor)


def one_shape(full, quarter, kind, index, name, before, idle, statement, check):
    got, same, error = full.measure(kind, index, before, idle, statement, check)
    small, small_same, small_error = quarter.measure(kind, index, before, idle, statement, check)
    row = dict(kind=kind, name=name, stock=got["stock"], fsq=got["fsq"], small=small, note=error or small_error)
    row["same"] = same and small_same
    row["ratio"] = ratio(got, 1_000)
    big, little = ratio(got, 1_000_000), ratio(small, 1_000_000)
    row["growth"] = math.log(big / little, 4) if big and little else None
    row["timeout"] = got["fsq"] is None
    row["why"] = [] if row["timeout"] else quarter.reasons(kind, index, before, statement)
    return row


def time_shapes(full, rows, shapes, reps):
    """Median wall time over interleaved runs, one at a time, with the time of opening removed."""
    def seconds(arm, kind, before, statement):
        with full.databases(kind, "") as db:
            return shell(full.arms[arm], db[arm], script(kind, before, statement))[3]

    opening = {arm: statistics.median(seconds(arm, "read", "", IDLE) for _ in range(2 * reps + 1)) for arm in full.arms}
    for row in rows:
        if row["kind"] in ("alone", "cold") or row["timeout"]:
            continue
        runs = {arm: [] for arm in full.arms}
        for rep in range(reps):
            for arm in sorted(full.arms, reverse=rep % 2 == 1):
                runs[arm].append(seconds(arm, row["kind"], *shapes[row["kind"], row["name"]]))
        wall = {arm: statistics.median(times) - opening[arm] for arm, times in runs.items()}
        # Below 5 ms the answer is process start-up noise.
        row["wall"] = wall["fsq"] / wall["stock"] if wall["stock"] >= 0.005 else None


def problems(row, limits, baseline):
    found = []
    if row["timeout"]:
        found.append(f"no answer in {TIMEOUT} s")
    elif not row["same"]:
        found.append(f"answer differs from stock: {row['note']}")
    if limits:
        worst, steepest = limits
        if row["ratio"] is not None and row["ratio"] > worst:
            found.append(f"ratio {row['ratio']:.1f} over {worst:g}")
        if row["growth"] is not None and row["growth"] > steepest:
            found.append(f"growth {row['growth']:+.2f} over {steepest:+.2f}")
    before = baseline.get(row["name"])
    if before and row["fsq"] and row["fsq"] > 1.05 * before and row["fsq"] - before > 1_000_000:
        found.append(f"instructions {before / 1e6:.0f}M -> {row['fsq'] / 1e6:.0f}M since the baseline")
    return found


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("arms", nargs=2, metavar="stock=CLI fsq=CLI")
    parser.add_argument("--work", required=True, help="a directory that does not exist yet, on a disk with 2 GB to spare")
    parser.add_argument("--out", required=True, help="JSON results; must not exist")
    parser.add_argument("--jobs", type=int, default=8, help="shapes at a time, each on a copy of the database (100 MB)")
    parser.add_argument("--gate", type=int, choices=sorted(GATES))
    parser.add_argument("--only", help="regular expression over shape names")
    parser.add_argument("--baseline", help="an earlier --out file")
    parser.add_argument("--wall", type=int, default=0, metavar="N")
    parser.add_argument("--journal", choices=("WAL", "DELETE"), default="WAL", help="the database's journal mode; stock makes DELETE files")
    parser.add_argument("--bound", choices=sorted(SPELLINGS), help="bind every constant with .parameter, as programs do, "
                        "spelled ?1, ? or :p1; leaves out shapes without a constant and scripts of several statements")
    args = parser.parse_args()
    arms = dict(arm.split("=", 1) for arm in args.arms)
    if set(arms) != {"stock", "fsq"}:
        parser.error("the arms are stock=CLI and fsq=CLI")
    if os.path.exists(args.out):
        parser.error(f"{args.out} exists")
    baseline = {}
    if args.baseline:
        with open(args.baseline) as fh:
            baseline = {row["name"]: row["fsq"] for row in json.load(fh)["rows"]}
    os.makedirs(args.work)

    started = time.perf_counter()
    jobs = [("read", n, "", IDLE, q, None) for n, q in READS.items()]
    jobs += [("cold", n, "", IDLE, q, None) for n, q in COLD.items()]
    jobs += [("alone", n, "", IDLE, q, c) for n, (q, c) in ALONE.items()]
    jobs += [("write", n, "", IDLE, q, c) for n, (q, c) in WRITES.items()]
    if args.bound:
        jobs = [(kind, name, *bound, check) for kind, name, _, _, statement, check in jobs
                if kind != "cold" and (bound := bind(statement, args.bound))]
    wanted = re.compile(args.only or "")
    numbered = [job for job in enumerate(jobs) if wanted.search(job[1][1])]
    idles = {before + idle for _, (_, _, before, idle, _, _) in numbered}
    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        full, quarter = pool.map(lambda scale: Size(args.work, scale, arms, idles, args.jobs, args.journal), (4, 1))
    provenance = dict(
        host=platform.node(), kernel=platform.release(), load_before=os.getloadavg(),
        governor=first_line("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"),
        arms={arm: dict(path=cli, sha256=sha256(cli)) for arm, cli in arms.items()},
        started=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    )

    def run(job):
        index, (kind, name, before, idle, statement, check) = job
        return one_shape(full, quarter, kind, index, name, before, idle, statement, check)

    with concurrent.futures.ThreadPoolExecutor(args.jobs) as pool:
        # The write shapes share one database per engine, so they run one after another.
        chain = pool.submit(lambda: [run(job) for job in numbered if job[1][0] == "write"])
        rows = list(pool.map(run, [job for job in numbered if job[1][0] != "write"])) + chain.result()
    if args.wall:
        time_shapes(full, rows, {(kind, name): (before, sql) for kind, name, before, _, sql, _ in jobs}, args.wall)
    provenance.update(load_after=os.getloadavg(), seconds=round(time.perf_counter() - started, 1))

    limits = GATES.get(args.gate)
    rows.sort(key=lambda row: -(row["ratio"] if row["ratio"] is not None else math.inf))
    print(f"opening and a first read: stock {full.open['stock'] / 1e6:.1f}M, fsq {full.open['fsq'] / 1e6:.1f}M instructions; {provenance['seconds']} s")
    print(f"{'ratio':>9} {'growth':>7} {'wall':>6} {'stock':>10} {'fsq':>10}  shape")
    failed = 0
    for row in rows:
        row["problems"] = problems(row, limits, baseline)
        failed += bool(row["problems"])
        cell = lambda value, form: "-" if value is None else format(value, form)
        millions = lambda value: "-" if value is None else f"{value / 1e6:.1f}M"
        print(f"{cell(row['ratio'], '.2f'):>9} {cell(row['growth'], '+.2f'):>7} {cell(row.get('wall'), '.2f'):>6} "
              f"{millions(row['stock']):>10} {millions(row['fsq']):>10}  {row['name']}"
              + (f"  [{', '.join(row['why'])}]" if row["why"] else "") + (f"  ({row['note']})" if row["note"] and row["same"] else "")
              + "".join(f"  !! {p}" for p in row["problems"]))
    known = sorted(row["ratio"] for row in rows if row["ratio"] is not None)
    summary = dict(
        shapes=len(rows), median_ratio=round(statistics.median(known), 2) if known else None,
        at_or_under_stock=sum(r <= 1 for r in known), over_10x=sum(r > 10 for r in known), over_50x=sum(r > 50 for r in known),
        timeouts=sum(row["timeout"] for row in rows), wrong=sum(not row["same"] and not row["timeout"] for row in rows),
        steeper_than_stock=sum((row["growth"] or 0) > 0.25 for row in rows), failed=failed,
    )
    print("\n" + ", ".join(f"{key.replace('_', ' ')} {value}" for key, value in summary.items()))
    with open(args.out, "x") as fh:
        json.dump(dict(gate=args.gate, bound=args.bound, provenance=provenance, open=full.open, summary=summary, rows=rows), fh, indent=1)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
