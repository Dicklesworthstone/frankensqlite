//! Functions of the C API that concern the library as a whole: its keywords
//! and compile-time options, patterns, random bytes, mutexes, and the settings
//! and statistics of the process.

use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int, c_uint, c_void};
use std::sync::atomic::Ordering;
use std::sync::{Condvar, LazyLock, Mutex, PoisonError};
use std::thread::ThreadId;

use fsqlite_func::ScalarFunction;
use fsqlite_func::builtins::RandomblobFunc;
use fsqlite_types::value::{SqliteValue, sql_glob, sql_like};

use super::{
    AppPointer, ERROR_LOG, ErrorLog, SQLITE_BUSY, SQLITE_ERROR, SQLITE_MISUSE, SQLITE_OK, Sqlite3,
    URI_FILENAMES, c_string_truncate_on_nul, sqlite3_free, sqlite3_vmprintf,
};

// ── Keywords ────────────────────────────────────────────────────────

/// The keywords of SQLite, in the order in which it numbers them.
const KEYWORDS: [&str; 147] = [
    "REINDEX",
    "INDEXED",
    "INDEX",
    "DESC",
    "ESCAPE",
    "EACH",
    "CHECK",
    "KEY",
    "BEFORE",
    "FOREIGN",
    "FOR",
    "IGNORE",
    "REGEXP",
    "EXPLAIN",
    "INSTEAD",
    "ADD",
    "DATABASE",
    "AS",
    "SELECT",
    "TABLE",
    "LEFT",
    "THEN",
    "END",
    "DEFERRABLE",
    "ELSE",
    "EXCLUDE",
    "DELETE",
    "TEMPORARY",
    "TEMP",
    "OR",
    "ISNULL",
    "NULLS",
    "SAVEPOINT",
    "INTERSECT",
    "TIES",
    "NOTNULL",
    "NOT",
    "NO",
    "NULL",
    "LIKE",
    "EXCEPT",
    "TRANSACTION",
    "ACTION",
    "ON",
    "NATURAL",
    "ALTER",
    "RAISE",
    "EXCLUSIVE",
    "EXISTS",
    "CONSTRAINT",
    "INTO",
    "OFFSET",
    "OF",
    "SET",
    "TRIGGER",
    "RANGE",
    "GENERATED",
    "DETACH",
    "HAVING",
    "GLOB",
    "BEGIN",
    "INNER",
    "REFERENCES",
    "UNIQUE",
    "QUERY",
    "WITHOUT",
    "WITH",
    "OUTER",
    "RELEASE",
    "ATTACH",
    "BETWEEN",
    "NOTHING",
    "GROUPS",
    "GROUP",
    "CASCADE",
    "ASC",
    "DEFAULT",
    "CASE",
    "COLLATE",
    "CREATE",
    "CURRENT_DATE",
    "IMMEDIATE",
    "JOIN",
    "INSERT",
    "MATCH",
    "PLAN",
    "ANALYZE",
    "PRAGMA",
    "MATERIALIZED",
    "DEFERRED",
    "DISTINCT",
    "IS",
    "UPDATE",
    "VALUES",
    "VIRTUAL",
    "ALWAYS",
    "WHEN",
    "WHERE",
    "RECURSIVE",
    "ABORT",
    "AFTER",
    "RENAME",
    "AND",
    "DROP",
    "PARTITION",
    "AUTOINCREMENT",
    "TO",
    "IN",
    "CAST",
    "COLUMN",
    "COMMIT",
    "CONFLICT",
    "CROSS",
    "CURRENT_TIMESTAMP",
    "CURRENT_TIME",
    "CURRENT",
    "PRECEDING",
    "FAIL",
    "LAST",
    "FILTER",
    "REPLACE",
    "FIRST",
    "FOLLOWING",
    "FROM",
    "FULL",
    "LIMIT",
    "IF",
    "ORDER",
    "RESTRICT",
    "OTHERS",
    "OVER",
    "RETURNING",
    "RIGHT",
    "ROLLBACK",
    "ROWS",
    "ROW",
    "UNBOUNDED",
    "UNION",
    "USING",
    "VACUUM",
    "VIEW",
    "WINDOW",
    "DO",
    "BY",
    "INITIALLY",
    "ALL",
    "PRIMARY",
];

/// The number of keywords.
#[unsafe(no_mangle)]
pub extern "C" fn sqlite3_keyword_count() -> c_int {
    KEYWORDS.len() as c_int
}

/// Point `name` at keyword number `index`, counted from 0, and set `length` to
/// its length. The text is not terminated.
///
/// # Safety
/// `name` and `length` must be valid for a write.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_keyword_name(
    index: c_int,
    name: *mut *const c_char,
    length: *mut c_int,
) -> c_int {
    let keyword = usize::try_from(index)
        .ok()
        .and_then(|index| KEYWORDS.get(index));
    let Some(keyword) = keyword else {
        return SQLITE_ERROR;
    };
    *name = keyword.as_ptr().cast();
    *length = keyword.len() as c_int;
    SQLITE_OK
}

/// Whether the `length` bytes at `text` are a keyword, in upper or lower case.
///
/// # Safety
/// `text` must be null or readable for `length` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_keyword_check(text: *const c_char, length: c_int) -> c_int {
    let Some(length) = usize::try_from(length).ok().filter(|_| !text.is_null()) else {
        return 0;
    };
    let text = std::slice::from_raw_parts(text.cast::<u8>(), length);
    let is_keyword = |keyword: &&str| keyword.as_bytes().eq_ignore_ascii_case(text);
    c_int::from(KEYWORDS.iter().any(is_keyword))
}

// ── Version and compile-time options ────────────────────────────────

/// What `sqlite_source_id()` answers.
#[unsafe(no_mangle)]
pub extern "C" fn sqlite3_sourceid() -> *const c_char {
    static SOURCE_ID: LazyLock<CString> =
        LazyLock::new(|| c_string_truncate_on_nul(fsqlite_types::FRANKENSQLITE_SOURCE_ID));
    SOURCE_ID.as_ptr()
}

/// Whether `PRAGMA compile_options` lists `name`, with or without its
/// `SQLITE_` in front.
///
/// # Safety
/// `name` must be null or a null-terminated C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_compileoption_used(name: *const c_char) -> c_int {
    if name.is_null() {
        return 0;
    }
    let name = CStr::from_ptr(name).to_string_lossy();
    c_int::from(fsqlite_func::builtins::sqlite_compileoption_used(&name))
}

/// Entry number `index` of `PRAGMA compile_options`, counted from 0, or null.
#[unsafe(no_mangle)]
pub extern "C" fn sqlite3_compileoption_get(index: c_int) -> *const c_char {
    static OPTIONS: LazyLock<Vec<CString>> = LazyLock::new(|| {
        fsqlite_func::builtins::sqlite_compile_options()
            .iter()
            .map(|option| c_string_truncate_on_nul(option))
            .collect()
    });
    usize::try_from(index)
        .ok()
        .and_then(|index| OPTIONS.get(index))
        .map_or(std::ptr::null(), |option| option.as_ptr())
}

// ── Patterns ────────────────────────────────────────────────────────

/// 0 if `text` matches the GLOB pattern `pattern`, like the operator.
///
/// # Safety
/// `pattern` and `text` must be null or null-terminated C strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_strglob(pattern: *const c_char, text: *const c_char) -> c_int {
    match_pattern(pattern, text, sql_glob)
}

/// 0 if `text` matches the LIKE pattern `pattern`, like the operator with its
/// ESCAPE character `escape`, or without one if that is 0.
///
/// # Safety
/// `pattern` and `text` must be null or null-terminated C strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_strlike(
    pattern: *const c_char,
    text: *const c_char,
    escape: c_uint,
) -> c_int {
    let escape = char::from_u32(escape).filter(|&escape| escape != '\0');
    match_pattern(pattern, text, |pattern, text| {
        sql_like(pattern, text, escape)
    })
}

/// 0 for a match. Two null strings match, and a null one matches no other.
unsafe fn match_pattern(
    pattern: *const c_char,
    text: *const c_char,
    matches: impl FnOnce(&str, &str) -> bool,
) -> c_int {
    if pattern.is_null() || text.is_null() {
        return c_int::from(pattern.is_null() != text.is_null());
    }
    let pattern = CStr::from_ptr(pattern).to_string_lossy();
    let text = CStr::from_ptr(text).to_string_lossy();
    c_int::from(!matches(&pattern, &text))
}

// ── Random bytes ────────────────────────────────────────────────────

/// Fill the `count` bytes at `buffer` as `randomblob()` does.
///
/// # Safety
/// `buffer` must be null or writable for `count` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_randomness(count: c_int, buffer: *mut c_void) {
    // Without a buffer SQLite only gives its generator a new seed.
    if count < 1 || buffer.is_null() {
        return;
    }
    let count = SqliteValue::Integer(i64::from(count));
    if let Ok(SqliteValue::Blob(bytes)) = RandomblobFunc.invoke(&[count]) {
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), buffer.cast(), bytes.len());
    }
}

// ── Mutexes ─────────────────────────────────────────────────────────

const SQLITE_MUTEX_RECURSIVE: c_int = 1;
/// The number of mutexes that exist from the start, whose types follow.
const STATIC_MUTEX_COUNT: usize = 12;

/// A mutex that the thread which has it may enter again.
pub struct Sqlite3Mutex {
    /// The thread that has it, and how often it entered.
    holder: Mutex<Option<(ThreadId, usize)>>,
    left: Condvar,
}

impl Sqlite3Mutex {
    const fn new() -> Self {
        Self {
            holder: Mutex::new(None),
            left: Condvar::new(),
        }
    }

    /// Enter it, if necessary after another thread left it when `wait` is set.
    fn enter(&self, wait: bool) -> bool {
        let this_thread = std::thread::current().id();
        let mut holder = self.holder.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            match holder.as_mut() {
                None => {
                    *holder = Some((this_thread, 1));
                    return true;
                }
                Some((thread, entered)) if *thread == this_thread => {
                    *entered += 1;
                    return true;
                }
                Some(_) if !wait => return false,
                Some(_) => {
                    holder = self
                        .left
                        .wait(holder)
                        .unwrap_or_else(PoisonError::into_inner);
                }
            }
        }
    }

    fn leave(&self) {
        let mut holder = self.holder.lock().unwrap_or_else(PoisonError::into_inner);
        match holder.as_mut() {
            Some((_, entered)) if *entered > 1 => *entered -= 1,
            _ => *holder = None,
        }
        drop(holder);
        self.left.notify_one();
    }
}

static STATIC_MUTEXES: [Sqlite3Mutex; STATIC_MUTEX_COUNT] =
    [const { Sqlite3Mutex::new() }; STATIC_MUTEX_COUNT];

/// A mutex for the application: a new one for `SQLITE_MUTEX_FAST` and
/// `SQLITE_MUTEX_RECURSIVE`, which here are the same, and for the numbers of
/// the static ones always the same.
///
/// The library itself uses none of them. Null for any other `kind`.
#[unsafe(no_mangle)]
pub extern "C" fn sqlite3_mutex_alloc(kind: c_int) -> *mut Sqlite3Mutex {
    if (0..=SQLITE_MUTEX_RECURSIVE).contains(&kind) {
        return Box::into_raw(Box::new(Sqlite3Mutex::new()));
    }
    usize::try_from(kind - SQLITE_MUTEX_RECURSIVE - 1)
        .ok()
        .and_then(|index| STATIC_MUTEXES.get(index))
        .map_or(std::ptr::null_mut(), |mutex| {
            std::ptr::from_ref(mutex).cast_mut()
        })
}

/// Free a mutex that `sqlite3_mutex_alloc` made. The static ones stay.
///
/// # Safety
/// `mutex` must be null or from `sqlite3_mutex_alloc`, and no thread may use it
/// any more.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_mutex_free(mutex: *mut Sqlite3Mutex) {
    let is_static = STATIC_MUTEXES.as_ptr_range().contains(&mutex.cast_const());
    if !mutex.is_null() && !is_static {
        drop(Box::from_raw(mutex));
    }
}

/// Enter `mutex`, once no other thread has it. Null is no mutex.
///
/// # Safety
/// `mutex` must be null or a valid mutex.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_mutex_enter(mutex: *mut Sqlite3Mutex) {
    if let Some(mutex) = mutex.as_ref() {
        mutex.enter(true);
    }
}

/// Enter `mutex`, or answer `SQLITE_BUSY` if another thread has it.
///
/// # Safety
/// `mutex` must be null or a valid mutex.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_mutex_try(mutex: *mut Sqlite3Mutex) -> c_int {
    match mutex.as_ref() {
        Some(mutex) if !mutex.enter(false) => SQLITE_BUSY,
        _ => SQLITE_OK,
    }
}

/// Leave `mutex`, which the calling thread entered.
///
/// # Safety
/// `mutex` must be null or a valid mutex.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_mutex_leave(mutex: *mut Sqlite3Mutex) {
    if let Some(mutex) = mutex.as_ref() {
        mutex.leave();
    }
}

/// The mutex of `db`: null, as in a SQLite whose `sqlite3_threadsafe` is 2,
/// which the functions above take as one that never makes anyone wait.
///
/// # Safety
/// `_db` must be null or a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_db_mutex(_db: *mut Sqlite3) -> *mut Sqlite3Mutex {
    std::ptr::null_mut()
}

// ── Settings of the process ─────────────────────────────────────────

pub const SQLITE_CONFIG_SINGLETHREAD: c_int = 1;
pub const SQLITE_CONFIG_MULTITHREAD: c_int = 2;
pub const SQLITE_CONFIG_MEMSTATUS: c_int = 9;
pub const SQLITE_CONFIG_LOOKASIDE: c_int = 13;
pub const SQLITE_CONFIG_LOG: c_int = 16;
pub const SQLITE_CONFIG_URI: c_int = 17;
pub const SQLITE_CONFIG_COVERING_INDEX_SCAN: c_int = 20;
pub const SQLITE_CONFIG_MMAP_SIZE: c_int = 22;

/// Change a setting of the library, at any time.
///
/// `SQLITE_CONFIG_LOG` and `SQLITE_CONFIG_URI` do what SQLite documents.
/// `SQLITE_CONFIG_SINGLETHREAD` and `SQLITE_CONFIG_MULTITHREAD` hold anyway,
/// and the settings about memory statistics, lookaside memory, covering index
/// scans and memory-mapped files are accepted but have nothing to act on. All
/// others are refused with `SQLITE_ERROR`: among them
/// `SQLITE_CONFIG_SERIALIZED`, as one connection must not be used by two
/// threads at once, and those that give the library another allocator, mutex
/// or page cache.
///
/// # Safety
/// The arguments must be those that SQLite documents for `setting`. The
/// function of `SQLITE_CONFIG_LOG` must be safe to call from any thread.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_config(setting: c_int, mut arguments: ...) -> c_int {
    match setting {
        SQLITE_CONFIG_SINGLETHREAD
        | SQLITE_CONFIG_MULTITHREAD
        | SQLITE_CONFIG_MEMSTATUS
        | SQLITE_CONFIG_LOOKASIDE
        | SQLITE_CONFIG_COVERING_INDEX_SCAN
        | SQLITE_CONFIG_MMAP_SIZE => {}
        SQLITE_CONFIG_LOG => {
            let callback = arguments.next_arg::<*mut c_void>();
            let context = AppPointer(arguments.next_arg::<*mut c_void>());
            // SAFETY: the caller passes a function of this type, or null.
            let callback = std::mem::transmute::<
                *mut c_void,
                Option<unsafe extern "C" fn(*mut c_void, c_int, *const c_char)>,
            >(callback);
            let log = callback.map(|callback| ErrorLog { callback, context });
            *ERROR_LOG.lock().unwrap_or_else(PoisonError::into_inner) = log;
        }
        SQLITE_CONFIG_URI => {
            let enabled = arguments.next_arg::<c_int>() != 0;
            URI_FILENAMES.store(enabled, Ordering::Relaxed);
        }
        _ => return SQLITE_ERROR,
    }
    SQLITE_OK
}

/// Hand a message to the function that `SQLITE_CONFIG_LOG` set.
///
/// # Safety
/// As for `sqlite3_mprintf`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_log(code: c_int, format: *const c_char, arguments: ...) {
    if let Some(log) = ErrorLog::current()
        && !format.is_null()
    {
        let text = sqlite3_vmprintf(format, arguments);
        (log.callback)(log.context.get(), code, text);
        sqlite3_free(text.cast());
    }
}

/// Accept the wish that connections share their page caches, which they never
/// do: a transaction of one never sees what another has not committed.
#[unsafe(no_mangle)]
pub extern "C" fn sqlite3_enable_shared_cache(_enable: c_int) -> c_int {
    SQLITE_OK
}

/// Does nothing, as in SQLite: threads leave nothing behind.
#[unsafe(no_mangle)]
pub extern "C" fn sqlite3_thread_cleanup() {}

/// Does nothing, as in SQLite.
#[unsafe(no_mangle)]
pub extern "C" fn sqlite3_global_recover() -> c_int {
    SQLITE_OK
}

// ── Statistics of the process ───────────────────────────────────────

/// The bytes of memory in use: 0, as in a SQLite with
/// `SQLITE_CONFIG_MEMSTATUS` off. Nothing counts them.
#[unsafe(no_mangle)]
pub extern "C" fn sqlite3_memory_used() -> i64 {
    0
}

/// The most memory that was in use: 0, see `sqlite3_memory_used`.
#[unsafe(no_mangle)]
pub extern "C" fn sqlite3_memory_highwater(_reset: c_int) -> i64 {
    0
}

/// The number of `SQLITE_STATUS_*` counters.
const STATUS_COUNT: c_int = 10;

/// Counter `counter` of the library, now and at its highest: 0 for all, see
/// `sqlite3_memory_used`.
///
/// # Safety
/// `current` and `highest` must be null or valid for a write.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_status64(
    counter: c_int,
    current: *mut i64,
    highest: *mut i64,
    _reset: c_int,
) -> c_int {
    report_nothing((0..STATUS_COUNT).contains(&counter), current, highest)
}

/// `sqlite3_status64` with narrower counters.
///
/// # Safety
/// As for `sqlite3_status64`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_status(
    counter: c_int,
    current: *mut c_int,
    highest: *mut c_int,
    _reset: c_int,
) -> c_int {
    report_nothing((0..STATUS_COUNT).contains(&counter), current, highest)
}

/// The number of `SQLITE_DBSTATUS_*` counters.
const DATABASE_STATUS_COUNT: c_int = 14;

/// Counter `counter` of `db`, now and at its highest: 0 for all, since the
/// engine does not count what they are about.
///
/// # Safety
/// `db` must be null or a valid handle, `current` and `highest` null or valid
/// for a write.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_db_status(
    db: *mut Sqlite3,
    counter: c_int,
    current: *mut c_int,
    highest: *mut c_int,
    _reset: c_int,
) -> c_int {
    if db.is_null() {
        return SQLITE_MISUSE;
    }
    if !(0..DATABASE_STATUS_COUNT).contains(&counter) {
        return SQLITE_ERROR;
    }
    report_nothing(true, current, highest)
}

unsafe fn report_nothing<T: Default>(exists: bool, current: *mut T, highest: *mut T) -> c_int {
    if !exists || current.is_null() || highest.is_null() {
        return SQLITE_MISUSE;
    }
    *current = T::default();
    *highest = T::default();
    SQLITE_OK
}

#[cfg(test)]
mod tests {
    use std::ptr::null;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    use super::*;

    #[test]
    fn test_keywords_are_found_by_number_and_by_text() {
        unsafe {
            assert_eq!(sqlite3_keyword_count(), 147);
            let (mut name, mut length) = (null(), 0);
            for (index, keyword) in (0..).zip(KEYWORDS) {
                let found = sqlite3_keyword_name(index, &raw mut name, &raw mut length);
                assert_eq!(found, SQLITE_OK);
                let text = std::slice::from_raw_parts(name.cast::<u8>(), length as usize);
                assert_eq!(text, keyword.as_bytes());
                assert_eq!(sqlite3_keyword_check(name, length), 1);
            }
            for index in [-1, 147] {
                let found = sqlite3_keyword_name(index, &raw mut name, &raw mut length);
                assert_eq!(found, SQLITE_ERROR);
            }
            for (text, length, expected) in [
                (c"select", 6, 1),
                (c"Selects", 6, 1),
                (c"Selects", 7, 0),
                (c"", 0, 0),
                (c"sel", -1, 0),
                (c"rowid", 5, 0),
                (c"concurrent", 10, 0),
            ] {
                assert_eq!(sqlite3_keyword_check(text.as_ptr(), length), expected);
            }
            assert_eq!(sqlite3_keyword_check(null(), 4), 0);
        }
    }

    #[test]
    fn test_patterns_match_like_the_operators() {
        unsafe {
            for (pattern, text, expected) in [
                (c"*.txt", c"a.txt", 0),
                (c"*.TXT", c"a.txt", 1),
                (c"[a-c]?", c"bx", 0),
                (c"[^a-c]?", c"bx", 1),
                (c"", c"", 0),
            ] {
                let found = sqlite3_strglob(pattern.as_ptr(), text.as_ptr());
                assert_eq!(found, expected, "{pattern:?} {text:?}");
            }
            for (pattern, text, escape, expected) in [
                (c"A%", c"abc", 0, 0),
                (c"a_c", c"ABC", 0, 0),
                (c"a\\%", c"abc", u32::from('\\'), 1),
                (c"a\\%", c"a%", u32::from('\\'), 0),
            ] {
                let found = sqlite3_strlike(pattern.as_ptr(), text.as_ptr(), escape);
                assert_eq!(found, expected, "{pattern:?} {text:?}");
            }
            assert_eq!(sqlite3_strglob(null(), null()), 0);
            assert_ne!(sqlite3_strglob(null(), c"".as_ptr()), 0);
            assert_ne!(sqlite3_strlike(c"%".as_ptr(), null(), 0), 0);
        }
    }

    #[test]
    fn test_random_bytes_fill_the_buffer_alone() {
        unsafe {
            let mut buffer = [0_u8; 40];
            sqlite3_randomness(32, buffer.as_mut_ptr().cast());
            assert_ne!(buffer[..32], [0; 32]);
            assert_eq!(buffer[32..], [0; 8]);
            let first = buffer;
            sqlite3_randomness(0, buffer.as_mut_ptr().cast());
            sqlite3_randomness(-4, buffer.as_mut_ptr().cast());
            sqlite3_randomness(4, std::ptr::null_mut());
            assert_eq!(buffer, first);
            sqlite3_randomness(32, buffer.as_mut_ptr().cast());
            assert_ne!(buffer, first);
        }
    }

    #[test]
    fn test_a_mutex_admits_one_thread_at_a_time() {
        unsafe {
            let fixed = sqlite3_mutex_alloc(2);
            assert_eq!(fixed, sqlite3_mutex_alloc(2));
            assert_ne!(fixed, sqlite3_mutex_alloc(13));
            assert!(sqlite3_mutex_alloc(14).is_null());
            assert!(sqlite3_mutex_alloc(-1).is_null());
            sqlite3_mutex_free(fixed);
            assert_eq!(sqlite3_mutex_try(fixed), SQLITE_OK);
            sqlite3_mutex_leave(fixed);

            let mutex = sqlite3_mutex_alloc(SQLITE_MUTEX_RECURSIVE);
            let shared = Arc::new((AppPointer(mutex.cast()), AtomicUsize::new(0)));
            // Entered twice, it must be left twice.
            sqlite3_mutex_enter(mutex);
            assert_eq!(sqlite3_mutex_try(mutex), SQLITE_OK);
            sqlite3_mutex_leave(mutex);
            let (sender, tried) = std::sync::mpsc::channel();
            let threads: Vec<_> = (0..4)
                .map(|_| {
                    let (shared, sender) = (Arc::clone(&shared), sender.clone());
                    std::thread::spawn(move || {
                        let mutex = shared.0.get().cast();
                        sender.send(sqlite3_mutex_try(mutex)).unwrap();
                        for _ in 0..500 {
                            sqlite3_mutex_enter(mutex);
                            let seen = shared.1.load(Ordering::Relaxed);
                            std::hint::spin_loop();
                            shared.1.store(seen + 1, Ordering::Relaxed);
                            sqlite3_mutex_leave(mutex);
                        }
                    })
                })
                .collect();
            for _ in &threads {
                assert_eq!(tried.recv(), Ok(SQLITE_BUSY));
            }
            assert_eq!(shared.1.load(Ordering::Relaxed), 0);
            sqlite3_mutex_leave(mutex);
            for thread in threads {
                thread.join().unwrap();
            }
            assert_eq!(shared.1.load(Ordering::Relaxed), 2_000);
            sqlite3_mutex_free(mutex);

            sqlite3_mutex_enter(std::ptr::null_mut());
            sqlite3_mutex_leave(std::ptr::null_mut());
            assert_eq!(sqlite3_mutex_try(std::ptr::null_mut()), SQLITE_OK);
        }
    }

    #[test]
    fn test_options_and_counters() {
        unsafe {
            let mut count = 0;
            while !sqlite3_compileoption_get(count).is_null() {
                assert_eq!(
                    sqlite3_compileoption_used(sqlite3_compileoption_get(count)),
                    1
                );
                count += 1;
            }
            assert!(count > 0);
            assert!(sqlite3_compileoption_get(-1).is_null());
            assert_eq!(sqlite3_compileoption_used(c"NOSUCH_OPTION".as_ptr()), 0);
            assert_eq!(sqlite3_compileoption_used(null()), 0);
            assert!(!CStr::from_ptr(sqlite3_sourceid()).is_empty());

            let (mut current, mut highest) = (-1, -1);
            let status = |counter, current, highest| sqlite3_status(counter, current, highest, 0);
            assert_eq!(status(0, &raw mut current, &raw mut highest), SQLITE_OK);
            assert_eq!((current, highest), (0, 0));
            assert_eq!(
                status(10, &raw mut current, &raw mut highest),
                SQLITE_MISUSE
            );
            assert_eq!(
                status(0, std::ptr::null_mut(), &raw mut highest),
                SQLITE_MISUSE
            );
        }
    }
}
