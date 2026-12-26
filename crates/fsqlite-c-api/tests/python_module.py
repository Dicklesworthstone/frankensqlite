"""Run Python's own sqlite3 module on this library and on SQLite, and compare.

usage: python_module.py LIBRARY [NAME]   (as for binding_client.py; Linux only)

The module finds its library by the name libsqlite3.so.0. One client process
gets SQLite under that name and one gets LIBRARY. Both run the same calls,
which must print the same, and each then reads the database file of the other.
"""

import ctypes
import difflib
import math
import os
from pathlib import Path
import platform
import signal
import sqlite3
import struct
import subprocess
import sys
import tempfile
import threading


def show(label, value):
    print(f"{label}: {value!r}")


def attempt(label, call):
    """Show what `call` returns, or the error it raises."""
    try:
        value = call()
    except (sqlite3.Error, sqlite3.Warning, OverflowError, ValueError, TypeError) as error:
        name = getattr(error, "sqlite_errorname", None)
        print(f"{label}: {type(error).__name__} {name}: {error}")
    else:
        show(label, value)


def rows(connection, sql, *parameters):
    return connection.execute(sql, *parameters).fetchall()


def statements(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE TABLE parcel(id INTEGER PRIMARY KEY, depot TEXT NOT NULL,"
                   " weight REAL CHECK(weight > 0), proof BLOB, code VARCHAR(10) UNIQUE)")
    show("description of DDL", cursor.description)
    cursor.executemany("INSERT INTO parcel(depot, weight, proof, code) VALUES (?, ?, ?, ?)", [
        ("Montréal", 1.5, b"\x00\xff", "a"),
        ("with\0nul", 2.25, b"", "b"),
        ("", 3.0, None, "c"),
    ])
    show("rowcount of executemany", cursor.rowcount)
    show("in transaction", connection.in_transaction)
    connection.commit()
    show("after commit", (connection.in_transaction, connection.total_changes))
    cursor.execute("INSERT INTO parcel(depot, weight) VALUES (:depot, @weight)",
                   {"depot": "named", "weight": 4})
    show("lastrowid", cursor.lastrowid)
    cursor.execute("SELECT id, depot AS place, weight * 2, proof FROM parcel ORDER BY id DESC")
    show("description", [column[0] for column in cursor.description])
    show("fetchone", cursor.fetchone())
    show("fetchmany", cursor.fetchmany(2))
    show("fetchall", cursor.fetchall())
    show("returning", rows(connection, "UPDATE parcel SET weight = 5 WHERE id = 1 RETURNING id, weight"))
    connection.rollback()
    show("after rollback", rows(connection, "SELECT id, weight FROM parcel"))
    cursor.executescript("CREATE TABLE log(line); INSERT INTO log VALUES ('one; two');"
                         "INSERT INTO log VALUES (3); -- end")
    show("script", rows(connection, "SELECT * FROM log"))
    for label, sql, parameters in [
        ("unique", "INSERT INTO parcel(depot, weight, code) VALUES ('x', 1, 'a')", ()),
        ("not null", "INSERT INTO parcel(weight) VALUES (1)", ()),
        ("check", "INSERT INTO parcel(depot, weight) VALUES ('x', -1)", ()),
        ("primary key", "INSERT INTO parcel(id, depot) VALUES (1, 'x')", ()),
        ("datatype", "INSERT INTO parcel(id, depot) VALUES ('x', 'x')", ()),
        ("no table", "SELECT * FROM missing", ()),
        ("no column", "SELECT missing FROM parcel", ()),
        ("no function", "SELECT missing(1)", ()),
        ("syntax", "SELEC 1", ()),
        ("two statements", "SELECT 1; SELECT 2", ()),
        ("too few values", "SELECT ?, ?", (1,)),
        ("too large", "SELECT ?", (2**63,)),
        ("comment only", "-- nothing", ()),
    ]:
        attempt(label, lambda: rows(connection, sql, parameters))
    connection.rollback()
    with connection:
        connection.execute("DELETE FROM log")
    show("context manager", rows(connection, "SELECT count(*) FROM log"))
    show("complete", [sqlite3.complete_statement(sql) for sql in
                      ("select 1;", "select 1", "select ';", "-- ;", "/* a */ select 1; -- b\n",
                       "create trigger t after insert on x begin select 1;",
                       "create trigger t after insert on x begin select 1; end;")])
    show("dump", list(connection.iterdump()))


def values(connection):
    for value in (0, -1, 2**63 - 1, -(2**63), 1.5, 1e300, -0.0, math.inf, math.nan, "", "é𝄞\0z",
                  b"", b"\0\1", None):
        show(f"value {value!r}", rows(connection, "SELECT ?1, typeof(?1), length(?1)", (value,)))
    connection.execute("CREATE TABLE event(day date, at timestamp, flag boolean, n)")
    sqlite3.register_converter("boolean", lambda text: text == b"1")
    typed = sqlite3.connect(":memory:", detect_types=sqlite3.PARSE_DECLTYPES | sqlite3.PARSE_COLNAMES)
    typed.execute("CREATE TABLE event(flag boolean, other)")
    typed.execute("INSERT INTO event VALUES (1, 1), (0, 0)")
    show("declared types", rows(typed, "SELECT flag, other, other AS 'o [boolean]', flag + 0 FROM event"))
    typed.close()
    connection.row_factory = sqlite3.Row
    row = connection.execute("SELECT 1 AS a, 'x' AS b").fetchone()
    show("row", (row.keys(), row["B"], tuple(row)))
    connection.row_factory = None
    connection.text_factory = bytes
    show("bytes", rows(connection, "SELECT 'é'"))
    connection.text_factory = str
    attempt("not UTF-8", lambda: rows(connection, "SELECT CAST(x'ff' AS TEXT)"))


class Sum:
    def __init__(self):
        self.total = 0

    def step(self, value):
        self.total += value

    def inverse(self, value):
        self.total -= value

    def value(self):
        return self.total

    def finalize(self):
        return self.total


class Broken(Sum):
    def step(self, value):
        raise ValueError("step")


def functions(connection):
    connection.executescript("CREATE TABLE n(x INTEGER, name TEXT);"
                             "INSERT INTO n VALUES (3, 'b'), (1, 'A'), (2, 'a'), (NULL, 'B')")
    connection.create_function("echo", 1, lambda value: value, deterministic=True)
    for value in (7, 2.5, "té\0xt", b"\0b", b"", "", None):
        show(f"echo {value!r}", rows(connection, "SELECT echo(?1), typeof(echo(?1))", (value,)))
    connection.create_function("arguments", -1, lambda *args: repr(args))
    show("variadic", rows(connection, "SELECT arguments(), arguments(1, 'a', x'00', NULL, 2.5)"))
    connection.create_function("upper", 1, lambda value: "mine")
    show("override", rows(connection, "SELECT upper('a')"))
    connection.create_function("upper", 1, None)
    attempt("removed override", lambda: rows(connection, "SELECT upper('a')"))
    connection.create_function("fail", 0, lambda: 1 // 0)
    attempt("raises", lambda: rows(connection, "SELECT fail()"))
    connection.create_function("huge", 0, lambda: 2**64)
    attempt("result too large", lambda: rows(connection, "SELECT huge()"))
    attempt("wrong arity", lambda: rows(connection, "SELECT echo(1, 2)"))
    show("in an index", rows(connection, "CREATE INDEX by_echo ON n(echo(x))"))
    show("by index", rows(connection, "SELECT name FROM n WHERE echo(x) = 2"))
    connection.execute("DROP INDEX by_echo")

    connection.create_aggregate("total_of", 1, Sum)
    show("aggregate", rows(connection, "SELECT total_of(x) FROM n WHERE x IS NOT NULL"))
    show("empty aggregate", rows(connection, "SELECT total_of(x) FROM n WHERE 0"))
    show("groups", rows(connection, "SELECT lower(name), total_of(x) FROM n WHERE x > 0"
                                    " GROUP BY lower(name) ORDER BY 1"))
    connection.create_aggregate("broken", 1, Broken)
    attempt("aggregate raises", lambda: rows(connection, "SELECT broken(x) FROM n"))
    attempt("aggregate as window", lambda: rows(connection, "SELECT total_of(x) OVER () FROM n"))
    if hasattr(connection, "create_window_function"):
        connection.create_window_function("window_of", 1, Sum)
        show("window", rows(connection, "SELECT x, window_of(x) OVER (ORDER BY x ROWS 1 PRECEDING)"
                                        " FROM n WHERE x > 0 ORDER BY x"))
        show("window as aggregate", rows(connection, "SELECT window_of(x) FROM n WHERE x > 0"))
        connection.create_window_function("window_of", 1, None)
        attempt("removed window", lambda: rows(connection, "SELECT window_of(x) FROM n"))

    connection.create_collation("backwards", lambda a, b: (a < b) - (a > b))
    show("collation", rows(connection, "SELECT name FROM n ORDER BY name COLLATE backwards"))
    connection.create_collation("backwards", None)
    attempt("removed collation",
            lambda: rows(connection, "SELECT name FROM n ORDER BY name COLLATE backwards"))


LONG_QUERY = ("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 100000000)"
              " SELECT count(*) FROM c")


def callbacks(connection):
    connection.set_progress_handler(lambda: 1, 1000)
    attempt("progress handler stops", lambda: rows(connection, LONG_QUERY))
    connection.set_progress_handler(None, 0)
    show("after the handler", rows(connection, "SELECT 1"))
    timer = threading.Timer(0.2, connection.interrupt)
    timer.start()
    attempt("interrupt", lambda: rows(connection, LONG_QUERY))
    timer.join()
    show("after the interrupt", rows(connection, "SELECT 2"))

    traced = []
    connection.set_trace_callback(traced.append)
    connection.execute("CREATE TABLE traced(a, b)")
    connection.execute("INSERT INTO traced VALUES (?, ?)", (1, "it's"))
    connection.execute("SELECT * FROM traced WHERE a = :a", {"a": 1.5}).fetchall()
    connection.commit()
    connection.set_trace_callback(None)
    connection.execute("SELECT 3")
    show("traced", traced)


def blobs(connection):
    if not hasattr(connection, "blobopen"):
        return
    connection.executescript("CREATE TABLE file(id INTEGER PRIMARY KEY, name TEXT UNIQUE, content BLOB);"
                             " INSERT INTO file VALUES (1, 'a', zeroblob(12)), (2, 'b', x'0102'), (3, 'c', 3)")
    with connection.blobopen("file", "content", 1) as blob:
        blob.write(b"hello")
        blob.seek(2, os.SEEK_CUR)
        show("size and position", (len(blob), blob.tell()))
        blob[0] = ord("H")
        blob[8:12] = b"tail"
        show("parts", (blob[0], blob[1:5], blob[-4:], blob[::4]))
        attempt("write beyond the end", lambda: blob.write(b"x" * 20))
        show("rest", blob.read())
        show("in transaction", connection.in_transaction)
        connection.execute("INSERT INTO file(name, content) VALUES ('d', x'07')")
        show("after another row's change", blob[0:5])
        connection.execute("UPDATE file SET name = 'z' WHERE id = 1")
        attempt("after its row's change", lambda: blob[0:5])
    connection.commit()
    attempt("closed blob", lambda: len(blob))
    show("stored", rows(connection, "SELECT id, name, content FROM file"))
    with connection.blobopen("file", "content", 2, readonly=True) as blob:
        attempt("write to a read-only blob", lambda: blob.write(b"x"))
        show("read-only", blob.read(1))
    for place in (("nowhere", "content", 1), ("file", "nothing", 1), ("file", "content", 9),
                  ("file", "content", 3), ("file", "name", 1)):
        attempt(f"open {place}", lambda: connection.blobopen(*place).close())
    attempt("open in an unknown database", lambda: connection.blobopen("file", "content", 1, name="nowhere"))


def copies(connection):
    connection.executescript("CREATE TABLE big(x); WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL"
                             " SELECT x + 1 FROM c WHERE x < 400) INSERT INTO big"
                             " SELECT hex(zeroblob(50)) FROM c")
    target = sqlite3.connect(":memory:")
    progress = []
    connection.backup(target, pages=3, progress=lambda *step: progress.append(step))
    show("backup steps", (progress[0][0], progress[-1][0], progress[-1][1] == 0))
    show("backup", rows(target, "SELECT count(*), sum(length(x)) FROM big"))
    attempt("backup to itself", lambda: connection.backup(connection))
    attempt("backup of an unknown database", lambda: connection.backup(target, name="nowhere"))
    target.close()
    if hasattr(connection, "serialize"):
        data = connection.serialize()
        show("serialized", (data[:16], len(data) % 4096))
        copy = sqlite3.connect(":memory:")
        show("empty database", len(copy.serialize()))
        copy.execute("CREATE TABLE replaced(x)")
        copy.deserialize(data)
        show("deserialized", (rows(copy, "SELECT count(*) FROM big"),
                              rows(copy, "SELECT count(*) FROM sqlite_schema WHERE name = 'replaced'"),
                              rows(copy, "PRAGMA integrity_check")))
        copy.execute("INSERT INTO big VALUES (1)")
        copy.commit()
        attempt("serialize an unknown database", lambda: copy.serialize(name="nowhere"))
        copy.close()


SOURCES_SCHEMA = """
CREATE TABLE t(Id INTEGER PRIMARY KEY AUTOINCREMENT, a TEXT NOT NULL, "b c" VARCHAR(10) COLLATE NOCASE, n);
CREATE TABLE plain(x INT, y);
CREATE TABLE wr(k TEXT PRIMARY KEY, v REAL) WITHOUT ROWID;
CREATE VIEW v AS SELECT id AS i, a AS renamed, a || 'x' AS made, "b c" FROM t;
CREATE VIEW vv(p, q) AS SELECT i, renamed FROM v;
CREATE VIEW vu AS SELECT a FROM t UNION SELECT x FROM plain;
CREATE TEMP TABLE scratch(s TEXT, a INT);
CREATE TEMP VIEW tv AS SELECT a, rowid FROM t;
CREATE TEMP TABLE other_plain(x INT);
ATTACH ':memory:' AS Other;
CREATE TABLE other.t(z BLOB, a REAL);
CREATE TABLE other.only(o TEXT);
CREATE VIEW other.ov AS SELECT o AS oo, z FROM only, t;
CREATE TRIGGER into_v INSTEAD OF INSERT ON v BEGIN SELECT 1; END;
"""
SOURCES = """
SELECT * FROM t
SELECT rowid, oid, id, _rowid_ FROM t
SELECT rowid, x FROM plain
SELECT t.a, T.ID, main.t.a FROM t
SELECT u.a, u.rowid FROM t AS u
SELECT main.t.a, other.t.a, other.t.rowid FROM main.t, other.t
SELECT * FROM wr
SELECT a AS q, a + 1, +a, a COLLATE NOCASE, CAST(a AS INT), 'lit', NULL, ?1 FROM t
SELECT * FROM v
SELECT * FROM vv
SELECT q FROM (SELECT * FROM vv)
SELECT * FROM vu
SELECT * FROM (SELECT a FROM t UNION ALL SELECT x FROM plain)
SELECT a FROM t UNION ALL SELECT x FROM plain
SELECT a FROM t UNION SELECT x FROM plain ORDER BY 1
SELECT (SELECT a FROM t), (SELECT max(a) FROM t), (SELECT t.a), (SELECT x FROM plain UNION SELECT a FROM t) FROM t
SELECT scratch.a, t.a FROM scratch JOIN t
SELECT * FROM tv
SELECT * FROM temp.scratch
SELECT * FROM OTHER.t
SELECT * FROM only
SELECT * FROM ov
SELECT a, t.a, o.a FROM t LEFT JOIN other.t AS o USING (a)
SELECT a, t.a, o.a FROM t RIGHT JOIN other.t AS o USING (a)
SELECT a, t.a, o.a FROM t FULL JOIN other.t AS o USING (a)
SELECT * FROM t NATURAL JOIN scratch
SELECT * FROM t NATURAL FULL JOIN scratch
WITH c AS (SELECT a, id FROM t) SELECT * FROM c
WITH c(p, q) AS (SELECT a, id FROM t) SELECT q, p FROM c AS d
WITH RECURSIVE n(i) AS (SELECT id FROM t UNION ALL SELECT i + 1 FROM n WHERE i < 3) SELECT i FROM n
WITH RECURSIVE n(i, j) AS (SELECT id, a FROM t UNION ALL SELECT i + 1, j FROM n WHERE i < 3) SELECT i, j FROM n
SELECT * FROM (VALUES (1, 2))
VALUES (1, 2)
SELECT name, type, rowid FROM sqlite_master
SELECT name FROM sqlite_schema
SELECT name FROM sqlite_temp_master
SELECT name FROM other.sqlite_master
SELECT key, value FROM json_each('[1]')
SELECT max(a), count(*), a FROM t GROUP BY a
SELECT a, sum(id) OVER (ORDER BY a) FROM t
SELECT s.* FROM (SELECT a, n + 1 AS m FROM t) AS s
SELECT * FROM (t JOIN plain)
SELECT CASE WHEN 1 THEN a END, (a), ((id)) FROM t
INSERT INTO t(a) VALUES (1) RETURNING id, a AS z, *, a || 1, rowid
UPDATE t SET a = 1 RETURNING id, a, "b c"
DELETE FROM other.t RETURNING a, rowid
DELETE FROM other.t RETURNING *
INSERT INTO other.only VALUES ('x') RETURNING *, rowid
UPDATE only SET o = 'y' RETURNING O, *
INSERT INTO v(i) VALUES (1) RETURNING *, MADE
INSERT INTO scratch VALUES (1, 2) RETURNING s
INSERT INTO t(a) VALUES (1)
PRAGMA table_info(t)
""".strip().splitlines()
TABLE_COLUMNS = [
    (None, "t", "id"), (None, "T", "a"), (None, "t", "B C"), ("main", "t", None), (None, "t", "rowid"),
    (None, "plain", "rowid"), (None, "plain", "x"), (None, "plain", "y"), (None, "plain", "nope"),
    (None, "nope", "x"), (None, "nope", None), (None, "v", "i"), (None, "v", None), (None, "wr", "k"),
    (None, "wr", "rowid"), (None, "wr", None), ("other", "t", "a"), ("OTHER", "t", "z"), ("nope", "t", "a"), ("temp", "scratch", "s"),
    (None, "scratch", "a"), (None, "only", "o"), (None, "sqlite_master", "name"), (None, "sqlite_schema", None),
]


def column_sources(_):
    """Which table columns the result columns show. The module has no way to
    ask for that, so this calls its library."""
    library = ctypes.CDLL("libsqlite3.so.0")
    library.sqlite3_errmsg.restype = ctypes.c_char_p
    asked = [getattr(library, f"sqlite3_column_{part}")
             for part in ("name", "decltype", "database_name", "table_name", "origin_name")]
    for function in asked:
        function.restype = ctypes.c_char_p
    database, statement = ctypes.c_void_p(), ctypes.c_void_p()
    library.sqlite3_open(b":memory:", ctypes.byref(database))
    show("schema", library.sqlite3_exec(database, SOURCES_SCHEMA.encode(), None, None, None))
    for sql in SOURCES:
        show(sql, library.sqlite3_prepare_v2(database, sql.encode(), -1, ctypes.byref(statement), None))
        for column in range(-1, library.sqlite3_column_count(statement) + 1):
            show(f"  column {column}", [function(statement, column) for function in asked])
        library.sqlite3_finalize(statement)
    for names in TABLE_COLUMNS:
        texts = [ctypes.c_char_p(), ctypes.c_char_p()]
        flags = [ctypes.c_int(-1) for _ in range(3)]
        code = library.sqlite3_table_column_metadata(
            database, *(name and name.encode() for name in names), *map(ctypes.byref, texts + flags))
        error = library.sqlite3_errmsg(database) if code else None
        show(f"metadata of {names}", (code, error, [output.value for output in texts + flags]))
    show("metadata without outputs",
         library.sqlite3_table_column_metadata(database, None, b"t", b"a", None, None, None, None, None))
    library.sqlite3_close(database)


REAL, WIDE = ctypes.c_double, ctypes.c_longlong
PRINTED = [
    (b"plain",), (b"",), (b"%",), (b"100%%|%5%|",), (b"%d %i %u %x %X %o", -5, 7, -1, 255, 255, 8),
    (b"%ld %lld %lu %llx", WIDE(-2**40), WIDE(-2**63), WIDE(2**40), WIDE(-1)), (b"%d", WIDE(2**32 + 7)),
    (b"%5d|%-5d|%05d|%+d|% d|%.3d|%,d", 42, 42, -42, 42, 42, 7, 1234567), (b"%#x %#X %#o %#x", 255, 255, 8, 0),
    (b"%*d|%-*d|%*d|%.*d|%.*d", 6, 42, 6, 42, -6, 42, 4, 42, -4, 42), (b"%050d|%.60d|%,.45d", 1, 2, 3),
    (b"%f %.3f %10.2f|%+f", REAL(1.5), REAL(2.0), REAL(-3.14159), REAL(0.0)),
    (b"%e %.2E %g %G %!g %,.2f", *map(REAL, (12345.678, 0.00012, 0.0001, 1e20, 100.0, 1234567.891))),
    (b"%f %g %05g", REAL(math.inf), REAL(-math.inf), REAL(math.nan)),
    (b"%s|%10s|%-10s|%.2s|%.*s", b"text", b"right", b"left", b"cut", 3, b"abcdef"), (b"%s|%q|%Q|%w|%z", *[None] * 5),
    (b"%!.2s|%!5s|%.2s", *["äöü".encode()] * 3), (b"%q|%Q|%w|%.3q|%10Q|", *[b"it's \"x\""] * 5),
    (b"%c|%5c|%-5c|%.3c", 65, 66, 67, 68), (b"%c%c%c%c", 0xE9, 0x20AC, 0x1F600, 0xD800), (b"%c after", 0),
    (b"%r %r %r %r %05r %+r", 1, 12, 23, 104, 1, 2), (b"%p", ctypes.c_void_p(0xABCDEF)), (b"%s %y %s", b"before", b"after"),
    (b"%.5", 1), (b"%-", 1), (b"%l", 1), (b"%T", b"internal"), (b"%s", b"x" * 500), (b"%200d", 5),
]


def printed(_):
    """The printf family, which the module does not call."""
    library = ctypes.CDLL("libsqlite3.so.0")
    library.sqlite3_free.argtypes = [ctypes.c_void_p]
    library.sqlite3_str_new.restype = ctypes.c_void_p
    for name in ("mprintf", "vmprintf", "snprintf", "vsnprintf", "str_finish", "str_value"):
        getattr(library, f"sqlite3_{name}").restype = ctypes.c_void_p

    def taken(text):
        copy = text and ctypes.string_at(text)
        library.sqlite3_free(text)
        return copy

    for format, *arguments in PRINTED:
        show(f"mprintf {format}", taken(library.sqlite3_mprintf(format, *arguments)))
        for size in (0, 1, 2, 8, 40, 64):
            buffer = ctypes.create_string_buffer(b"~" * 80)
            same = library.sqlite3_snprintf(size, buffer, format, *arguments) == ctypes.addressof(buffer)
            show(f"  in {size}", (same, buffer.value, buffer.raw[size:] == b"~" * (80 - size) + b"\0"))
    # SQLite 3.54.1 puts a NUL into such a number near the end of a buffer.
    show("number on the left", taken(library.sqlite3_mprintf(b"%-10.2f|", REAL(2.5))))
    given = library.sqlite3_mprintf(b"%s", b"given away")
    show("%z", taken(library.sqlite3_mprintf(b"<%z>", ctypes.c_void_p(given))))
    unended = ctypes.create_string_buffer(b"abc", 3)
    show("no NUL", taken(library.sqlite3_mprintf(b"%.3s|%.*q|%!.2Q", unended, 2, unended, unended)))
    count = ctypes.c_int()
    show("%n", (taken(library.sqlite3_mprintf(b"four%n more", ctypes.byref(count))), count.value))
    if sys.platform == "linux" and platform.machine() == "x86_64":
        # A va_list whose registers are used up: every argument is in memory.
        memory = (ctypes.c_uint64 * 3)(2**64 - 3, ctypes.addressof(unended), 0x4000000000000000)
        ended = ctypes.create_string_buffer(b"list")
        memory[1] = ctypes.addressof(ended)
        listed = struct.pack("IIQQ", 48, 176, ctypes.addressof(memory), 0)
        show("vmprintf", taken(library.sqlite3_vmprintf(b"%d %s %g", ctypes.create_string_buffer(listed))))
        buffer = ctypes.create_string_buffer(6)
        library.sqlite3_vsnprintf(6, buffer, b"%d %s %g", ctypes.create_string_buffer(listed))
        show("vsnprintf", buffer.value)

    def state(string):
        value = library.sqlite3_str_value(string)
        return (library.sqlite3_str_errcode(string), library.sqlite3_str_length(string),
                value and ctypes.string_at(value))

    string = ctypes.c_void_p(library.sqlite3_str_new(None))
    show("new string", state(string))
    for step in (("appendf", b"%d-%s", 5, b"five"), ("append", b"abcdef", 3), ("appendall", b" all"),
                 ("appendchar", 4, ctypes.c_char(b"!")), ("appendf", b"%n", ctypes.byref(count)), ("append", b"", 0),
                 ("reset",), ("appendf", b"%s", b"again")):
        getattr(library, f"sqlite3_str_{step[0]}")(string, *step[1:])
        show(f"str_{step[0]}", (state(string), count.value))
    show("finish", taken(library.sqlite3_str_finish(string)))
    show("finish an empty string", taken(library.sqlite3_str_finish(ctypes.c_void_p(library.sqlite3_str_new(None)))))
    string = ctypes.c_void_p(library.sqlite3_str_new(None))
    library.sqlite3_str_appendall(string, b"")
    show("finish after an empty text", taken(library.sqlite3_str_finish(string)))
    database = ctypes.c_void_p()
    library.sqlite3_open(b":memory:", ctypes.byref(database))
    library.sqlite3_limit(database, 0, 40)
    string = ctypes.c_void_p(library.sqlite3_str_new(database))
    for count_of in (30, 9, 1, 1):
        library.sqlite3_str_appendchar(string, count_of, ctypes.c_char(b"x"))
        show(f"{count_of} more bytes of 40", state(string))
    library.sqlite3_str_reset(string)
    library.sqlite3_str_appendall(string, b"late")
    show("after the error", state(string))
    show("finish after the error", taken(library.sqlite3_str_finish(string)))
    library.sqlite3_close(database)


def databases(_):
    """The databases of a connection, and who decides about waiting for a lock.
    The module has no way to ask for either."""
    library = ctypes.CDLL("libsqlite3.so.0")
    for name in ("db_name", "db_filename", "errmsg"):
        getattr(library, f"sqlite3_{name}").restype = ctypes.c_char_p
    decide = ctypes.CFUNCTYPE(ctypes.c_int, ctypes.c_void_p, ctypes.c_int)
    library.sqlite3_busy_handler.argtypes = [ctypes.c_void_p, decide, ctypes.c_void_p]
    asked = []

    def opened(path, flags):
        database = ctypes.c_void_p()
        show("open", library.sqlite3_open_v2(path.encode(), ctypes.byref(database), flags, None))
        return database

    def execute(database, sql):
        asked.clear()
        code = library.sqlite3_exec(database, sql.encode(), None, None, None)
        show(f"  {hidden(sql)}", (code, code and hidden(library.sqlite3_errmsg(database).decode()), asked[:]))

    def hidden(text):
        return text and text.replace(folder, "FOLDER")

    def tell(database):
        for name in (None, b"main", b"MAIN", b"temp", b"two", b"Two", b"memory", b"nope", b""):
            file = library.sqlite3_db_filename(database, name)
            show(f"  {name}", (hidden(file and file.decode()), library.sqlite3_db_readonly(database, name)))
        show("  names", [library.sqlite3_db_name(database, number) for number in range(-1, 6)])

    with tempfile.TemporaryDirectory() as folder:
        folder = os.path.realpath(folder)
        one = opened(f"{folder}/one.db", 6)
        tell(one)
        for sql in ("CREATE TABLE t(a)", f"ATTACH '{folder}/two.db' AS Two", "CREATE TABLE two.t(a)",
                    "ATTACH ':memory:' AS memory", "CREATE TEMP TABLE x(a)"):
            execute(one, sql)
        tell(one)
        execute(one, "DETACH two")
        tell(one)
        same = [ctypes.cast(library.sqlite3_db_name(one, 0), ctypes.c_char_p).value for _ in range(2)]
        show("same name", same)
        answer = ctypes.c_char_p()
        for operation, name in ((12, None), (12, b"memory"), (12, b"nope"), (9999, None)):
            show(f"file control {operation} {name}",
                 (library.sqlite3_file_control(one, name, operation, ctypes.byref(answer)), answer.value))
        show("temporary name", library.sqlite3_file_control(one, None, 16, ctypes.byref(answer)))
        show("nothing there", not os.path.exists(answer.value) and os.path.isdir(os.path.dirname(answer.value)))
        show("hints", [library.sqlite3_file_control(one, None, operation, ctypes.byref(ctypes.c_longlong(4096)))
                       for operation in (5, 6)])
        show("memory", (library.sqlite3_release_memory(1 << 20), library.sqlite3_db_release_memory(one)))
        library.sqlite3_close(one)
        reader = opened(f"{folder}/one.db", 1)
        execute(reader, f"ATTACH '{folder}/two.db' AS two")
        tell(reader)
        library.sqlite3_close(reader)

        library.sqlite3_db_name.restype = ctypes.c_char_p
        writer, waiting = (opened(f"{folder}/busy.db", 6) for _ in range(2))
        for sql in ("PRAGMA journal_mode = WAL", "CREATE TABLE t(a)", "BEGIN IMMEDIATE", "INSERT INTO t VALUES (1)"):
            execute(writer, sql)
        three_times = decide(lambda context, count: asked.append((context, count)) or count < 3)
        never = decide(lambda context, count: asked.append((context, count)) or 0)
        commit_at_last = decide(lambda context, count: asked.append(count) or count < 2
                                or library.sqlite3_exec(writer, b"COMMIT", None, None, None) == 0)
        library.sqlite3_busy_handler(waiting, three_times, 7)
        for sql in ("INSERT INTO t VALUES (2)", "BEGIN IMMEDIATE", "SELECT * FROM t", "PRAGMA busy_timeout"):
            execute(waiting, sql)
        library.sqlite3_busy_handler(waiting, commit_at_last, None)
        execute(waiting, "INSERT INTO t VALUES (3)")
        execute(waiting, "CREATE TABLE two_rows(a CHECK (a = 2)); INSERT INTO two_rows SELECT count(*) FROM t")
        for sql in ("BEGIN IMMEDIATE", "INSERT INTO t VALUES (4)"):
            execute(writer, sql)
        library.sqlite3_busy_handler(waiting, never, None)
        execute(waiting, "INSERT INTO t VALUES (5)")
        library.sqlite3_busy_timeout(waiting, 10)
        execute(waiting, "INSERT INTO t VALUES (5)")
        library.sqlite3_busy_handler(waiting, never, None)
        execute(waiting, "PRAGMA busy_timeout = 10")
        execute(waiting, "INSERT INTO t VALUES (5)")
        library.sqlite3_busy_handler(waiting, never, None)
        library.sqlite3_busy_handler(waiting, decide(), None)
        execute(waiting, "INSERT INTO t VALUES (5)")
        library.sqlite3_close(waiting)
        library.sqlite3_close(writer)


UTF8, UTF16LE, UTF16BE, UTF16 = 1, 2, 3, 4
CALLER_KEEPS, LIBRARY_COPIES = None, ctypes.c_void_p(-1)
CALL = ctypes.CFUNCTYPE(None, ctypes.c_void_p, ctypes.c_int, ctypes.POINTER(ctypes.c_void_p))
END = ctypes.CFUNCTYPE(None, ctypes.c_void_p)


def direct_library():
    """The library as programs see it that call it without the module."""
    library = ctypes.CDLL("libsqlite3.so.0")
    for name in ("column_text", "column_name", "column_decltype", "errmsg", "errstr", "value_text"):
        getattr(library, f"sqlite3_{name}").restype = ctypes.c_char_p
    for name in ("column_text16", "column_name16", "column_decltype16", "column_table_name16", "column_origin_name16",
                 "column_database_name16", "errmsg16", "column_value", "value_dup", "value_blob", "value_text16",
                 "value_text16le", "value_text16be", "get_auxdata", "set_auxdata", "get_clientdata", "trace",
                 "profile", "user_data"):
        getattr(library, f"sqlite3_{name}").restype = ctypes.c_void_p
    for name in ("value_type", "value_encoding", "value_bytes", "value_bytes16", "value_text", "value_text16",
                 "value_text16le", "value_text16be", "value_blob", "value_dup", "value_free", "free_table",
                 "aggregate_count", "user_data"):
        getattr(library, f"sqlite3_{name}").argtypes = [ctypes.c_void_p]
    library.sqlite3_result_value.argtypes = [ctypes.c_void_p] * 2
    library.sqlite3_result_zeroblob64.argtypes = [ctypes.c_void_p, ctypes.c_uint64]
    library.sqlite3_get_auxdata.argtypes = [ctypes.c_void_p, ctypes.c_int]
    library.sqlite3_set_auxdata.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, END]
    library.sqlite3_result_error16.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_int]
    library.sqlite3_result_error_code.argtypes = [ctypes.c_void_p, ctypes.c_int]
    for name in ("result_text16", "result_text16le", "result_text16be", "result_text"):
        getattr(library, f"sqlite3_{name}").argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_int, ctypes.c_void_p]
    library.sqlite3_result_blob64.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_uint64, ctypes.c_void_p]
    library.sqlite3_result_text64.argtypes = library.sqlite3_result_blob64.argtypes + [ctypes.c_ubyte]
    library.sqlite3_bind_blob64.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint64,
                                            ctypes.c_void_p]
    library.sqlite3_bind_text64.argtypes = library.sqlite3_bind_blob64.argtypes + [ctypes.c_ubyte]
    library.sqlite3_bind_text16.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_int,
                                            ctypes.c_void_p]
    library.sqlite3_bind_zeroblob64.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_uint64]
    library.sqlite3_bind_value.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p]
    library.sqlite3_bind_double.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_double]
    return library


def native(text):
    return text.encode(f"utf-16-{sys.byteorder[0]}e") + b"\0\0"


def from_utf16(library, address, size=None):
    """The UTF-16 text at `address` up to its terminator, or `size` bytes of it."""
    if not address:
        return None
    if size is None:
        size = 0
        while ctypes.string_at(address + size, 2) != b"\0\0":
            size += 2
    return ctypes.string_at(address, size).decode(f"utf-16-{sys.byteorder[0]}e", "replace")


def prepared(library, database, sql):
    statement = ctypes.c_void_p()
    code = library.sqlite3_prepare_v2(database, sql.encode(), -1, ctypes.byref(statement), None)
    if code:
        show(f"  cannot prepare {sql}", (code, library.sqlite3_errmsg(database)))
    return statement


def answers(library, database, sql):
    """The rows of `sql` as text, and how it ended."""
    statement = prepared(library, database, sql)
    found = []
    while (code := library.sqlite3_step(statement)) == 100:
        found.append([library.sqlite3_column_text(statement, column)
                      for column in range(library.sqlite3_column_count(statement))])
    message = library.sqlite3_errmsg(database) if code != 101 else None
    library.sqlite3_finalize(statement)
    show(sql, (found, code, message))


def application_functions(_):
    """What a function of the application learns about its arguments and calls,
    and the results that the module has no use for."""
    library = direct_library()
    database = ctypes.c_void_p()
    library.sqlite3_open(b":memory:", ctypes.byref(database))
    freed = []
    note_freed = END(freed.append)

    def text(context, value):
        value = value.encode()
        library.sqlite3_result_text64(context, value, len(value), LIBRARY_COPIES, UTF8)

    @CALL
    def describe(context, count, values):
        value = values[0]
        # Only a text has an encoding.
        told = [library.sqlite3_value_encoding(value)] if library.sqlite3_value_type(value) == 3 else []
        copy = library.sqlite3_value_dup(value)
        for asked in (value, copy):
            told.append(library.sqlite3_value_type(asked))
            wide = library.sqlite3_value_text16(asked)
            size = library.sqlite3_value_bytes16(asked)
            told += [from_utf16(library, wide, size), size, library.sqlite3_value_text(asked),
                     library.sqlite3_value_bytes(asked)]
        for order in ("le", "be"):
            wide = getattr(library, f"sqlite3_value_text16{order}")(value)
            told.append(wide and ctypes.string_at(wide, library.sqlite3_value_bytes16(value)))
        library.sqlite3_value_free(copy)
        text(context, repr(told))

    @CALL
    def remembered(context, count, values):
        kept = library.sqlite3_get_auxdata(context, 0)
        if not kept:
            library.sqlite3_set_auxdata(context, 0, 100 + library.sqlite3_value_bytes(values[0]), note_freed)
        library.sqlite3_set_auxdata(context, 5, 7, note_freed)
        text(context, f"{kept} {library.sqlite3_get_auxdata(context, 5)} {library.sqlite3_get_auxdata(context, 6)}")

    kinds = {
        "text16": lambda context: library.sqlite3_result_text16(context, native("wide é𝄞"), -1, LIBRARY_COPIES),
        "text16 cut": lambda context: library.sqlite3_result_text16(context, native("wide"), 4, LIBRARY_COPIES),
        "text16le": lambda context: library.sqlite3_result_text16le(context, "lé".encode("utf-16-le"), 4, LIBRARY_COPIES),
        "text16be": lambda context: library.sqlite3_result_text16be(context, "bé".encode("utf-16-be"), 4, LIBRARY_COPIES),
        "text64": lambda context: library.sqlite3_result_text64(context, native("sixty"), 10, LIBRARY_COPIES, UTF16),
        "null text": lambda context: library.sqlite3_result_text64(context, None, 3, CALLER_KEEPS, UTF8),
        "blob64": lambda context: library.sqlite3_result_blob64(context, b"\0\1\2", 3, LIBRARY_COPIES),
        "zeroblob64": lambda context: library.sqlite3_result_zeroblob64(context, 3),
        "zeroblob64 too long": lambda context: library.sqlite3_result_zeroblob64(context, 2**40),
        "blob64 too long": lambda context: library.sqlite3_result_blob64(context, b"x", 2**40, LIBRARY_COPIES),
        "error16": lambda context: library.sqlite3_result_error16(context, native("wide wrong"), -1),
        "error16 cut": lambda context: library.sqlite3_result_error16(context, native("wide wrong"), 8),
        "error code": lambda context: library.sqlite3_result_error_code(context, 19),
    }

    @CALL
    def result(context, count, values):
        kinds[library.sqlite3_value_text(values[0]).decode()](context)

    @CALL
    def same(context, count, values):
        library.sqlite3_result_value(context, values[count - 1])

    counted = []

    @CALL
    def step(context, count, values):
        counted.append(library.sqlite3_aggregate_count(context))

    @END
    def finish(context):
        counted.append(library.sqlite3_aggregate_count(context))
        text(context, repr(counted))
        counted.clear()

    functions = [("describe", 1, describe), ("remembered", 2, remembered), ("result", 1, result), ("same", -1, same)]
    for name, count, function in functions:
        library.sqlite3_create_function(database, name.encode(), count, UTF8, None, function, None, None)
    library.sqlite3_create_function(database, b"counted", 1, UTF8, None, None, step, finish)
    wide = CALL(lambda context, count, values: text(context, from_utf16(library, library.sqlite3_value_text16(values[0]))))
    code = library.sqlite3_create_function16(database, native("breit"), 1, UTF16, None, wide, None, None)
    show("create_function16", code)
    library.sqlite3_exec(database, b"CREATE TABLE t(a); INSERT INTO t VALUES ('x'), ('yy'), ('yy')", None, None, None)
    for value in ("'é𝄞'", "''", "x'6100'", "12", "2.50", "NULL"):
        answers(library, database, f"SELECT describe({value})")
    # Data for a value that comes again may be kept or not, so none does.
    for sql in ("SELECT remembered('key', a) FROM t", "SELECT remembered(a || rowid, 1) FROM t",
                "SELECT remembered('key', a), remembered('other', a) FROM t LIMIT 2"):
        answers(library, database, sql)
        show("  freed", sorted(freed))
        freed.clear()
    for kind in kinds:
        answers(library, database, f"SELECT quote(result('{kind}')), typeof(result('{kind}'))")
    answers(library, database, "SELECT quote(same(1, x'00')), quote(same('a')), quote(same(2.5, NULL))")
    answers(library, database, "SELECT counted(a) FROM t GROUP BY a ORDER BY a")
    answers(library, database, "SELECT counted(a) FROM t WHERE 0")
    answers(library, database, "SELECT breit('ä𝄞')")
    show("overload", [library.sqlite3_overload_function(database, name, count)
                      for name, count in ((b"substr", 2), (b"later", 1), (b"later", 1), (b"later", 2))])
    for sql in ("SELECT later(1)", "SELECT later(1, 2)", "SELECT later()", "SELECT substr('abc', 2)"):
        answers(library, database, sql)
    show("close", library.sqlite3_close(database))


def direct_statements(_):
    """Statements as programs use them that bind and read values the module
    does not know, or work in UTF-16."""
    library = direct_library()
    database = ctypes.c_void_p()
    show("open16", library.sqlite3_open16(native(":memory:"), ctypes.byref(database)))
    answers(library, database, "PRAGMA encoding")
    library.sqlite3_exec(database, b"CREATE TABLE t(a INTEGER PRIMARY KEY, \"b\xc3\xa9\" VARCHAR(9), c);"
                                   b"INSERT INTO t VALUES (1, 'z\xc3\xa9', 2.5), (2, NULL, x'00ff')", None, None, None)

    def bound(statement):
        code = library.sqlite3_step(statement)
        told = [library.sqlite3_column_text(statement, column)
                for column in range(library.sqlite3_column_count(statement))]
        library.sqlite3_reset(statement)
        return code, told

    statement = prepared(library, database, "SELECT quote(?1), typeof(?1)")
    for label, function, *arguments in (
        ("text64", "text64", b"abc", 2, LIBRARY_COPIES, UTF8),
        ("text64 UTF-16", "text64", native("wé"), 4, LIBRARY_COPIES, UTF16),
        ("text64 UTF-16BE", "text64", "wé".encode("utf-16-be"), 4, LIBRARY_COPIES, UTF16BE),
        ("text64 odd", "text64", native("odd"), 5, LIBRARY_COPIES, UTF16),
        ("text64 without a text", "text64", None, 5, CALLER_KEEPS, UTF8),
        ("text64 too long", "text64", b"abc", 2**40, LIBRARY_COPIES, UTF8),
        ("text16", "text16", native("wide"), -1, LIBRARY_COPIES),
        ("blob64", "blob64", b"\0\1", 2, LIBRARY_COPIES),
        ("blob64 of nothing", "blob64", b"", 0, LIBRARY_COPIES),
        ("blob64 too long", "blob64", b"x", 2**40, LIBRARY_COPIES),
        ("zeroblob64", "zeroblob64", 2),
        ("zeroblob64 too long", "zeroblob64", 2**40),
        ("NaN", "double", math.nan),
    ):
        code = getattr(library, f"sqlite3_bind_{function}")(statement, 1, *arguments)
        show(f"bind {label}", (code, bound(statement)))
    show("bind to a missing parameter", (library.sqlite3_bind_zeroblob64(statement, 2, 1),
                                         library.sqlite3_errmsg(database)))
    show("clear", (library.sqlite3_clear_bindings(statement), bound(statement)))

    source = prepared(library, database, "SELECT * FROM t ORDER BY a")
    show("columns", [[from_utf16(library, getattr(library, f"sqlite3_column_{part}16")(source, column))
                      for part in ("name", "decltype", "database_name", "table_name", "origin_name")]
                     for column in range(3)])
    while library.sqlite3_step(source) == 100:
        for column in range(4):
            value = library.sqlite3_column_value(source, column)
            same = value == library.sqlite3_column_value(source, column)
            show(f"bind column {column}", (library.sqlite3_bind_value(statement, 1, ctypes.c_void_p(value)), same,
                                           library.sqlite3_value_type(value), bound(statement)))
            wide = library.sqlite3_column_text16(source, column)
            show("  in UTF-16", from_utf16(library, wide, library.sqlite3_column_bytes16(source, column)))
    library.sqlite3_finalize(source)

    other = prepared(library, database, "SELECT ?1 || ?2, typeof(?2)")
    library.sqlite3_bind_text(other, 1, b"moved ", -1, LIBRARY_COPIES)
    library.sqlite3_bind_text(other, 2, b"over", -1, LIBRARY_COPIES)
    show("transfer to fewer parameters", (library.sqlite3_transfer_bindings(other, statement), bound(statement)))
    third = prepared(library, database, "SELECT ?2, ?1")
    show("transfer", (library.sqlite3_transfer_bindings(other, third), bound(third), bound(other)))
    for used in (statement, other, third):
        library.sqlite3_finalize(used)

    text = ctypes.create_string_buffer(native("SELECT 'é'; SELECT 2"))
    statement, tail = ctypes.c_void_p(), ctypes.c_void_p()
    for size in (-1, 20, 8):
        code = library.sqlite3_prepare16_v2(database, text, size, ctypes.byref(statement), ctypes.byref(tail))
        show(f"prepare16 of {size} bytes", (code, tail.value and tail.value - ctypes.addressof(text),
                                            code == 0 and bound(statement)))
        library.sqlite3_finalize(statement)
    code = library.sqlite3_prepare16_v2(database, native("SELECT fehlt_ä"), -1, ctypes.byref(statement), None)
    show("wrong statement", (code, from_utf16(library, library.sqlite3_errmsg16(database))))
    show("complete16", [library.sqlite3_complete16(native(sql)) for sql in ("select 1;", "select 1", "", "select ';")])
    for sql in ("SELECT 1", "SELECT nosuch", "SELECT 1 WHERE nosuch", "SELECT nosuch FROM t", "SELECT a, nosuch FROM t",
                "SELECT a FROM t WHERE t.nosuch = 1", "SELECT * FROM nosuch", "SELECT nosuch(1)",
                "SELECT a FROM t ORDER BY nosuch", "UPDATE t SET c = nosuch", "SELEC 1", "SELECT 'open", "SELECT a FROM",
                "INSERT INTO t(nosuch) VALUES (1)", "SELECT 1 1", "SELECT nosuch; SELECT 2", "SELEC 1; SELECT 2",
                "SELECT 'one'; SELECT 'open"):
        text = ctypes.create_string_buffer(sql.encode())
        code = library.sqlite3_prepare_v2(database, text, -1, ctypes.byref(statement), ctypes.byref(tail))
        show(f"error offset of {sql}", (code, library.sqlite3_error_offset(database),
                                        tail.value and tail.value - ctypes.addressof(text)))
        library.sqlite3_finalize(statement)

    # Double quotes around strings, also where a statement runs from its text.
    library.sqlite3_exec(database, b"ATTACH ':memory:' AS side; CREATE TABLE side.u(a, b);"
                                   b"INSERT INTO side.u VALUES (1, 'text')", None, None, None)
    for sql in ('SELECT max("text")', 'SELECT a, "word" FROM side.u WHERE b = "text"', 'INSERT INTO t SELECT 3, "text", "c"',
                'UPDATE t SET c = "b" WHERE a IN (SELECT a FROM side.u WHERE "b" = "text")',
                'UPDATE side.u SET b = "other" WHERE a = 1', "SELECT a, c FROM t", "SELECT * FROM side.u"):
        answers(library, database, sql)

    if hasattr(library, "sqlite3_stmt_explain"):
        for sql in ("SELECT a FROM t WHERE a = ?1", "EXPLAIN QUERY PLAN SELECT a FROM t WHERE a = ?1"):
            statement = prepared(library, database, sql)
            library.sqlite3_bind_int(statement, 1, 2)
            told = []
            for mode in (1, 0, 2, 0, 3, -1):
                told.append((library.sqlite3_stmt_explain(statement, mode), library.sqlite3_stmt_isexplain(statement),
                             library.sqlite3_column_count(statement), library.sqlite3_column_name(statement, 0)))
                told.append(None if library.sqlite3_stmt_isexplain(statement) else bound(statement))
            while library.sqlite3_step(statement) == 100:
                told.append(library.sqlite3_stmt_explain(statement, 1))
            told.append(library.sqlite3_stmt_explain(statement, 1))
            library.sqlite3_reset(statement)
            told.append(library.sqlite3_stmt_explain(statement, 1))
            library.sqlite3_finalize(statement)
            show(f"explain {sql}", told)
    statement = prepared(library, database, "SELECT count(*) FROM t")
    told = [bound(statement), bound(statement)]
    show("runs", (told, [library.sqlite3_stmt_status(statement, 6, reset) for reset in (0, 1, 0)]))
    library.sqlite3_exec(database, b"CREATE TABLE later(x)", None, None, None)
    # SQLite counts the attempt with the old schema as a run too.
    show("reprepares", (bound(statement), [library.sqlite3_stmt_status(statement, 5, reset) for reset in (0, 1, 0)]))
    library.sqlite3_finalize(statement)
    show("close", library.sqlite3_close(database))


def direct_connections(_):
    """What programs ask of a connection that the module does not."""
    library = direct_library()
    with tempfile.TemporaryDirectory() as folder:
        database = ctypes.c_void_p()
        library.sqlite3_open(f"{folder}/one.db".encode(), ctypes.byref(database))

        def execute(sql):
            code = library.sqlite3_exec(database, sql.encode(), None, None, None)
            if code:
                show(f"  {sql}", (code, library.sqlite3_errmsg(database)))

        def states():
            return [library.sqlite3_txn_state(database, name) for name in (b"main", b"side", b"nosuch", None)]

        for sql in ("PRAGMA journal_mode = WAL", "CREATE TABLE t(a UNIQUE, b)",
                    f"ATTACH '{folder}/two.db' AS side", "PRAGMA side.journal_mode = WAL", "CREATE TABLE side.u(a)",
                    "ATTACH ':memory:' AS memory", "INSERT INTO t VALUES (1, NULL), (2, 'two')"):
            execute(sql)
        told = [states()]
        for sql in ("BEGIN; SELECT * FROM t", "SELECT * FROM side.u", "INSERT INTO side.u VALUES (1)",
                    "INSERT INTO t VALUES (3, 'x')"):
            execute(sql)
            told.append(states())
        # A database that is attached joins the transaction with the first
        # write to it, in SQLite with a read already (bd-atttx).
        del told[2][1]
        show("transaction states", told)

        frames, copied = ctypes.c_int(), ctypes.c_int()

        def checkpoint(name, mode):
            code = library.sqlite3_wal_checkpoint_v2(database, name, mode, ctypes.byref(frames), ctypes.byref(copied))
            message = library.sqlite3_errmsg(database) if code else None
            show(f"checkpoint of {name} in mode {mode}",
                 (code, message, frames.value == copied.value, min(frames.value, 1)))

        checkpoint(b"main", 0)
        show("flush", library.sqlite3_db_cacheflush(database))
        execute("COMMIT")
        for name, mode in ((b"main", 1), (b"side", 3), (b"SIDE", 0), (b"memory", 0), (b"temp", 0), (b"nosuch", 0),
                           (None, 3), (b"", 2), (b"main", 4), (b"main", -2)):
            checkpoint(name, mode)
        show("old checkpoint", [library.sqlite3_wal_checkpoint(database, name) for name in (b"main", b"nosuch", None)])
        for frames_kept in (5, 0, -3, 1000):
            show(f"automatic checkpoint at {frames_kept}", library.sqlite3_wal_autocheckpoint(database, frames_kept))
            answers(library, database, "PRAGMA wal_autocheckpoint")

        table = ctypes.POINTER(ctypes.c_char_p)()
        count, width, message = ctypes.c_int(), ctypes.c_int(), ctypes.c_char_p()
        for sql in ("SELECT a, b AS bee FROM t ORDER BY a", "SELECT a FROM t WHERE 0", "CREATE TEMP TABLE x(a)",
                    "SELECT 1 AS p; SELECT 2 AS q", "SELECT 1; SELECT 2, 3", "SELECT a FROM t; SELECT nosuch", ""):
            code = library.sqlite3_get_table(database, sql.encode(), ctypes.byref(table), ctypes.byref(count),
                                             ctypes.byref(width), ctypes.byref(message))
            cells = table[:(count.value + 1) * width.value] if table else None
            show(f"get_table {sql}", (code, count.value, width.value, cells, message.value,
                                      library.sqlite3_errcode(database)))
            library.sqlite3_free_table(ctypes.cast(table, ctypes.c_void_p))

        freed = []
        note_freed = END(freed.append)
        told = [library.sqlite3_get_clientdata(database, b"one")]
        for name, pointer in ((b"one", 1), (b"two", 2), (b"one", 3), (b"two", None), (b"two", None), (b"three", 4)):
            told.append(library.sqlite3_set_clientdata(database, name, ctypes.c_void_p(pointer), note_freed))
            told.append((library.sqlite3_get_clientdata(database, name), freed[:]))
        show("client data", told)

        compare = ctypes.CFUNCTYPE(ctypes.c_int, ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p,
                                   ctypes.c_int, ctypes.c_void_p)
        by_length = compare(lambda _, left_size, left, right_size, right: left_size - right_size)
        needed = []

        @ctypes.CFUNCTYPE(None, ctypes.c_void_p, ctypes.c_void_p, ctypes.c_int, ctypes.c_char_p)
        def collation_needed(context, asking, encoding, name):
            needed.append((context, asking == database.value, encoding, name))
            if name != b"nowhere":
                library.sqlite3_create_collation(database, name, UTF8, None, by_length)

        show("collation needed", library.sqlite3_collation_needed(database, 9, collation_needed))
        for sql in ("SELECT 'bb' < 'a' COLLATE by_length", "SELECT 'bb' < 'a' COLLATE by_length",
                    "SELECT 1 FROM t ORDER BY b COLLATE nowhere"):
            answers(library, database, sql)
            show("  asked for", needed)
            needed.clear()

        traced = []
        note_text = ctypes.CFUNCTYPE(None, ctypes.c_void_p, ctypes.c_char_p)(lambda *told: traced.append(told))
        note_time = ctypes.CFUNCTYPE(None, ctypes.c_void_p, ctypes.c_char_p, ctypes.c_uint64)(
            lambda context, sql, time: traced.append((context, sql, "time")))
        show("trace", library.sqlite3_trace(database, note_text, 5))
        answers(library, database, "SELECT count(*) FROM t")
        show("another trace", library.sqlite3_trace(database, None, None))
        show("profile", library.sqlite3_profile(database, note_time, 6))
        answers(library, database, "SELECT max(a) FROM t")
        show("another profile", library.sqlite3_profile(database, None, None))
        show("traced", traced)
        lowest, highest = ctypes.c_int(-1), ctypes.c_int(-1)
        show("status", [library.sqlite3_db_status(database, 1000, ctypes.byref(lowest), ctypes.byref(highest), 0),
                        library.sqlite3_status(1000, ctypes.byref(lowest), ctypes.byref(highest), 0)])
        show("close", library.sqlite3_close(database))
        show("client data freed", sorted(freed))
        show("patterns", [library.sqlite3_strglob(b"a*[0-9]", b"abc7"), library.sqlite3_strglob(b"a*[0-9]", b"abc") != 0,
                          library.sqlite3_strlike(b"A%\\%", b"abc%", ord("\\")),
                          library.sqlite3_strlike(b"A%\\%", b"abc", ord("\\")) != 0])


def settings(connection):
    if hasattr(connection, "setlimit"):
        show("old limit", connection.setlimit(sqlite3.SQLITE_LIMIT_SQL_LENGTH, 20))
        show("new limit", connection.getlimit(sqlite3.SQLITE_LIMIT_SQL_LENGTH))
        attempt("statement over the limit", lambda: rows(connection, "SELECT 1 " + " " * 20 + ", 2"))
        connection.setlimit(sqlite3.SQLITE_LIMIT_SQL_LENGTH, 10**6)
        attempt("unknown limit", lambda: connection.getlimit(1000))
    if hasattr(connection, "setconfig"):
        option = sqlite3.SQLITE_DBCONFIG_ENABLE_FKEY
        show("foreign keys off", connection.getconfig(option))
        connection.setconfig(option)
        show("foreign keys on", (connection.getconfig(option), rows(connection, "PRAGMA foreign_keys")))
        connection.executescript("CREATE TABLE p(id INTEGER PRIMARY KEY); CREATE TABLE c(p REFERENCES p)")
        attempt("foreign key", lambda: rows(connection, "INSERT INTO c VALUES (1)"))
        connection.rollback()
        queries, tables = sqlite3.SQLITE_DBCONFIG_DQS_DML, sqlite3.SQLITE_DBCONFIG_DQS_DDL
        changes = ((queries, False), (tables, False), (queries, True), (tables, True))
        for step, (option, enable) in enumerate(changes):
            connection.setconfig(option, enable)
            show("strings in double quotes", (connection.getconfig(queries), connection.getconfig(tables)))
            attempt("query", lambda: rows(connection, 'SELECT "nope" FROM p'))
            attempt("index", lambda: rows(connection, f'CREATE INDEX i{step} ON p(id) WHERE id <> "nope"'))
    if hasattr(connection, "enable_load_extension"):
        show("extensions stay off", connection.enable_load_extension(False))
    cursor = connection.execute("SELECT 1")
    connection.close()
    attempt("closed connection", lambda: connection.execute("SELECT 1"))
    attempt("cursor of a closed connection", cursor.fetchone)
    attempt("missing folder", lambda: sqlite3.connect("/nonexistent/x.db"))


def file_database(path):
    connection = sqlite3.connect(path)
    connection.executescript("CREATE TABLE kept(id INTEGER PRIMARY KEY, x TEXT); CREATE INDEX by_x ON kept(x)")
    with connection:
        connection.executemany("INSERT INTO kept(x) VALUES (?)", [(f"row {n}",) for n in range(500)])
    connection.execute("DELETE FROM kept WHERE id % 2")
    show("other connection sees", rows(sqlite3.connect(path), "SELECT count(*) FROM kept"))
    connection.commit()
    connection.close()
    read_only = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)
    show("read-only", rows(read_only, "SELECT count(*), max(x) FROM kept"))
    attempt("write to read-only", lambda: rows(read_only, "DELETE FROM kept"))
    read_only.close()


def client(path):
    for part in (statements, values, functions, callbacks, blobs, copies, column_sources, printed, databases,
                 application_functions, direct_statements, direct_connections, settings):
        print(f"-- {part.__name__}")
        connection = sqlite3.connect(":memory:")
        part(connection)
        connection.close()
    print("-- file_database")
    file_database(path)


def verify(path):
    connection = sqlite3.connect(path)
    show("integrity", rows(connection, "PRAGMA integrity_check"))
    show("contents", rows(connection, "SELECT id, x FROM kept ORDER BY x"))
    connection.close()


def run(mode, path, library_folder):
    environment = dict(os.environ)
    if library_folder is not None:
        environment["LD_LIBRARY_PATH"] = str(library_folder)
    result = subprocess.run([sys.executable, "-I", __file__, mode, str(path)], env=environment,
                            capture_output=True, text=True, errors="replace", check=False)
    if result.returncode != 0:
        raise SystemExit(f"{mode} {path} exited {result.returncode}\n{result.stdout}\n{result.stderr}")
    ours = "fsqlite_c_api" in result.stderr
    if ours != (library_folder is not None):
        raise SystemExit("Python's sqlite3 module did not load the library under test: its own is"
                         f" {result.stderr or 'built in'}")
    return result.stdout


def compare(library):
    with tempfile.TemporaryDirectory() as directory:
        folder = Path(directory).resolve()
        libraries = folder / "lib"
        libraries.mkdir()
        (libraries / "libsqlite3.so.0").symlink_to(library.resolve(strict=True))
        outputs = [run("--client", folder / f"{name}.db", where)
                   for name, where in (("stock", None), ("ours", libraries))]
        # Each library reads the file that the other one wrote.
        outputs[0] += run("--verify", folder / "ours.db", None)
        outputs[1] += run("--verify", folder / "stock.db", libraries)
    if outputs[0] != outputs[1]:
        lines = [output.splitlines() for output in outputs]
        raise SystemExit("\n".join(difflib.unified_diff(*lines, "SQLite", "FrankenSQLite", lineterm="", n=0)))
    print(f"Python printed the same {len(outputs[0].splitlines())} lines on both libraries")


if __name__ == "__main__":
    signal.alarm(120)
    if sys.argv[1] in ("--client", "--verify"):
        loaded = {line.split()[-1] for line in Path("/proc/self/maps").read_text().splitlines()
                  if "sqlite" in line.rpartition("/")[2] and ".so" in line and "_sqlite3" not in line}
        print(*loaded, file=sys.stderr)
        (client if sys.argv[1] == "--client" else verify)(Path(sys.argv[2]))
    else:
        library = Path(sys.argv[1])
        if len(sys.argv) == 3:
            sys.path.insert(0, str(Path(__file__).parent))
            from binding_client import cargo_library
            library = cargo_library(library, sys.argv[2])
        compare(library)
