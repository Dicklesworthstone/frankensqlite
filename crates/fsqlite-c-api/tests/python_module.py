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
    for part in (statements, values, functions, callbacks, blobs, copies, column_sources, printed, databases, settings):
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
