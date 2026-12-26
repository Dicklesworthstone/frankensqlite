//! Opening a database by the name and the flags of `sqlite3_open_v2`.
//!
//! Where URIs are allowed, a name that starts with `file:` is one. It can
//! narrow the access, ask for a memory database, and let the connections of
//! this process share one. `ATTACH` reads its names under the options its own
//! connection was opened with, as SQLite does, so both go through here.

use super::{Connection, ConnectionEnv, FrankenError, Result, retry_busy_connection_bootstrap};
use fsqlite_error::ErrorCode;
use fsqlite_types::cx::Cx;
use fsqlite_types::flags::{AccessFlags, VfsOpenFlags};
use fsqlite_vfs::{DynVfs, MemoryVfs, MemoryVfsConfig, Vfs, VfsFile, WeakDynVfs};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

/// The VFS an ordinary file is opened on, by its name in SQLite.
const HOST_VFS: &str = if cfg!(windows) { "win32" } else { "unix" };

/// SQLite's other VFSes for files, whose locking this engine does not offer.
const OTHER_HOST_VFSES: &[&str] = if cfg!(windows) {
    &["win32-longpath", "win32-none", "win32-longpath-none"]
} else {
    &["unix-none", "unix-dotfile", "unix-excl"]
};

/// What a connection may do with the database it opens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenAccess {
    /// Read an existing database.
    ReadOnly,
    /// Read and write an existing database.
    ReadWrite,
    /// Read and write, and create the database if it does not exist.
    ReadWriteCreate,
}

/// The flags of `sqlite3_open_v2` that decide which database a name means.
///
/// A connection keeps them for the names its `ATTACH` statements give.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenOptions {
    /// The access; a URI can narrow it, never widen it.
    pub access: OpenAccess,
    /// `SQLITE_OPEN_URI`: read a name that starts with `file:` as a URI.
    pub uri: bool,
    /// `SQLITE_OPEN_SHAREDCACHE`: share a memory database that a URI names,
    /// as the URI parameter `cache=shared` asks for one. Files need no such
    /// request, since all connections to one see the same data.
    pub shared_cache: bool,
    /// `SQLITE_OPEN_MEMORY`: the database is in memory and has no file,
    /// whatever its name, unless a URI says `mode=`.
    pub memory: bool,
    /// `SQLITE_OPEN_NOFOLLOW`: refuse a file whose path goes through a
    /// symbolic link.
    pub no_follow: bool,
}

/// `SQLITE_CANTOPEN_SYMLINK`
const CANTOPEN_SYMLINK: i32 = ErrorCode::CantOpen as i32 | (6 << 8);

/// What SQLite says to a file that [`OpenOptions::no_follow`] keeps out.
fn refuse_symbolic_link(path: &str) -> Result<()> {
    if std::path::absolute(path).is_ok_and(|path| path.ancestors().any(Path::is_symlink)) {
        return Err(FrankenError::FunctionResultCode {
            code: CANTOPEN_SYMLINK,
            message: ErrorCode::message(CANTOPEN_SYMLINK).to_owned(),
        });
    }
    Ok(())
}

/// A memory database that the connections of this process share by its name.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum SharedMemoryName {
    /// `file:NAME?mode=memory&cache=shared`
    SharedCache(String),
    /// `file:/NAME?vfs=memdb`
    Memdb(String),
}

impl SharedMemoryName {
    /// A URI that names this database. It is also the path of the database on
    /// the VFS it has for itself.
    fn uri(&self) -> String {
        let (name, query) = match self {
            Self::SharedCache(name) => (name, "mode=memory&cache=shared"),
            Self::Memdb(name) => (name, "vfs=memdb"),
        };
        let mut uri = String::from("file:");
        if name.starts_with('/') {
            uri.push_str("//");
        }
        for character in name.chars() {
            match character {
                '%' => uri.push_str("%25"),
                '?' => uri.push_str("%3F"),
                '#' => uri.push_str("%23"),
                other => uri.push(other),
            }
        }
        uri.push('?');
        uri.push_str(query);
        uri
    }

    /// The storage of this database. The connections on it own it, and the
    /// last of them takes it away.
    fn storage(&self, config: MemoryVfsConfig) -> (DynVfs, Arc<Creation>) {
        let mut databases = SHARED_MEMORY_DATABASES
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(database) = databases.get(self)
            && let Some(vfs) = database.vfs.upgrade()
        {
            return (vfs, Arc::clone(&database.creation));
        }
        databases.retain(|_, database| database.vfs.upgrade().is_some());
        let vfs = DynVfs::new(MemoryVfs::for_shared_database(config));
        let creation = Arc::new(Creation::default());
        databases.insert(
            self.clone(),
            SharedMemoryDatabase {
                vfs: vfs.downgrade(),
                creation: Arc::clone(&creation),
            },
        );
        (vfs, creation)
    }
}

struct SharedMemoryDatabase {
    vfs: WeakDynVfs,
    creation: Arc<Creation>,
}

static SHARED_MEMORY_DATABASES: Mutex<BTreeMap<SharedMemoryName, SharedMemoryDatabase>> =
    Mutex::new(BTreeMap::new());

/// Whether a shared memory database has its first page yet. On a file the
/// namespace lock admits one creator at a time; here this does. Nothing waits
/// for it once the database exists.
#[derive(Debug, Default)]
struct Creation(AtomicU8);

impl Creation {
    const MISSING: u8 = 0;
    const RUNNING: u8 = 1;
    const DONE: u8 = 2;

    /// The right to create the database, `None` once it exists, and `Busy`
    /// while another connection creates it.
    fn claim(&self) -> Result<Option<CreationClaim<'_>>> {
        match self.0.compare_exchange(
            Self::MISSING,
            Self::RUNNING,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => Ok(Some(CreationClaim(self))),
            Err(Self::RUNNING) => Err(FrankenError::Busy),
            Err(_) => Ok(None),
        }
    }
}

/// Dropped without [`Self::finish`], it leaves the creation to the next one.
struct CreationClaim<'a>(&'a Creation);

impl CreationClaim<'_> {
    fn finish(self) {
        self.0.0.store(Creation::DONE, Ordering::Release);
    }
}

impl Drop for CreationClaim<'_> {
    fn drop(&mut self) {
        let _ = self.0.0.compare_exchange(
            Creation::RUNNING,
            Creation::MISSING,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

/// Where a database is.
#[derive(Debug, PartialEq, Eq)]
enum Location<'a> {
    File(Cow<'a, str>),
    PrivateMemory,
    SharedMemory(SharedMemoryName),
}

/// A name resolved before anything is opened or created. Keeping location and
/// access together prevents a read-only URI from being opened with the access
/// its caller had.
#[derive(Debug)]
struct ResolvedName<'a> {
    location: Location<'a>,
    access: OpenAccess,
    /// `immutable=1` (bd-j2dtf): read-only whatever `mode` says, with no
    /// locks and no WAL, as stock opens an immutable file.
    immutable: bool,
    /// `readonly_shm=1` (bd-tv006): the connection never writes the `-shm`.
    readonly_shm: bool,
}

fn uri_error(detail: impl Into<String>) -> FrankenError {
    FrankenError::FunctionError(detail.into())
}

fn hex_digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Decode the percent escapes of one component, AFTER the URI was split at its
/// raw delimiters. As in SQLite, '+' is a literal character, a malformed
/// escape stands for itself, and `%00` ends the component. A result that is
/// not UTF-8 has no representation here and is refused.
fn decode_uri_component(raw: &str) -> Result<Cow<'_, str>> {
    if !raw.as_bytes().contains(&b'%') {
        return Ok(Cow::Borrowed(raw));
    }
    let input = raw.as_bytes();
    let mut decoded = Vec::new();
    decoded
        .try_reserve_exact(input.len())
        .map_err(|_| FrankenError::OutOfMemory)?;
    let mut index = 0;
    while index < input.len() {
        if input[index] == b'%'
            && let Some((high, low)) = input
                .get(index + 1)
                .and_then(|byte| hex_digit(*byte))
                .zip(input.get(index + 2).and_then(|byte| hex_digit(*byte)))
        {
            let byte = (high << 4) | low;
            if byte == 0 {
                break;
            }
            decoded.push(byte);
            index += 3;
        } else {
            decoded.push(input[index]);
            index += 1;
        }
    }
    String::from_utf8(decoded)
        .map(Cow::Owned)
        .map_err(|_| uri_error("database URI is not valid UTF-8 after percent decoding"))
}

fn narrow_uri_mode(current: OpenAccess, requested: OpenAccess, value: &str) -> Result<OpenAccess> {
    let allowed = match current {
        OpenAccess::ReadOnly => requested == OpenAccess::ReadOnly,
        OpenAccess::ReadWrite => requested != OpenAccess::ReadWriteCreate,
        OpenAccess::ReadWriteCreate => true,
    };
    if allowed {
        Ok(requested)
    } else {
        Err(FrankenError::FunctionResultCode {
            code: ErrorCode::Perm as i32,
            message: format!("access mode not allowed: {value}"),
        })
    }
}

/// `sqlite3GetBoolean`, as `sqlite3_uri_boolean` reads a URI parameter: a
/// leading digit means its integer value, otherwise yes/on/true and
/// no/off/false in any case; anything else is `default`.
fn stock_uri_boolean(value: &str, default: bool) -> bool {
    let digits = &value[..value.bytes().take_while(u8::is_ascii_digit).count()];
    if !digits.is_empty() {
        return digits.bytes().any(|digit| digit != b'0');
    }
    let is_one_of = |words: [&str; 3]| words.iter().any(|word| value.eq_ignore_ascii_case(word));
    is_one_of(["yes", "on", "true"]) || (default && !is_one_of(["no", "off", "false"]))
}

fn unsupported_uri_option(key: &str, value: &str) -> FrankenError {
    FrankenError::NotImplemented(format!(
        "database URI option {key}={value} is not supported"
    ))
}

/// What the query of a URI asks for.
struct UriQuery {
    access: OpenAccess,
    /// `mode=memory`
    memory: bool,
    shared_cache: bool,
    /// `vfs=memdb`
    memdb: bool,
    immutable: bool,
    readonly_shm: bool,
}

/// Read the parameters of `query`. SQLite applies `mode`, `cache` and `vfs` in
/// their order, so the last of each decides, while the options its VFS looks
/// up by name take the first.
fn resolve_uri_query(query: &str, options: OpenOptions, vfs_name: &str) -> Result<UriQuery> {
    let mut access = options.access;
    let mut memory = options.memory;
    let mut shared_cache = options.shared_cache;
    let mut vfs = None;
    let mut immutable = None;
    let mut readonly_shm = None;
    let mut nolock = None;
    let mut psow = None;
    for parameter in query.split('&').filter(|parameter| !parameter.is_empty()) {
        let (key, value) = parameter.split_once('=').unwrap_or((parameter, ""));
        let key = decode_uri_component(key)?;
        let value = decode_uri_component(value)?;
        match key.as_ref() {
            "mode" => {
                let requested = match value.as_ref() {
                    "ro" => Some(OpenAccess::ReadOnly),
                    "rw" => Some(OpenAccess::ReadWrite),
                    "rwc" => Some(OpenAccess::ReadWriteCreate),
                    "memory" => None,
                    _ => return Err(uri_error(format!("no such access mode: {value}"))),
                };
                if let Some(requested) = requested {
                    access = narrow_uri_mode(access, requested, &value)?;
                    memory = false;
                } else {
                    // Preserve the caller's access ceiling across repeated
                    // mode parameters; memory must not reset it to writable.
                    memory = true;
                }
            }
            "cache" => {
                shared_cache = match value.as_ref() {
                    "private" => false,
                    "shared" => true,
                    _ => return Err(uri_error(format!("no such cache mode: {value}"))),
                };
            }
            "vfs" => vfs = Some(value),
            "immutable" => {
                immutable.get_or_insert_with(|| stock_uri_boolean(&value, false));
            }
            "readonly_shm" => {
                readonly_shm.get_or_insert_with(|| stock_uri_boolean(&value, false));
            }
            // Without locks, a writer would undermine the other connections.
            "nolock" => {
                if *nolock.get_or_insert_with(|| stock_uri_boolean(&value, false)) {
                    return Err(unsupported_uri_option(&key, &value));
                }
            }
            // Powersafe overwrite is what this engine assumes.
            "psow" => {
                if !*psow.get_or_insert_with(|| stock_uri_boolean(&value, true)) {
                    return Err(unsupported_uri_option(&key, &value));
                }
            }
            "modeof" => return Err(unsupported_uri_option(&key, &value)),
            // Unknown options are ignored, not appended to the filename.
            _ => {}
        }
    }
    let memdb = match vfs.as_deref() {
        None => false,
        Some("memdb") => true,
        Some(name) if name == vfs_name => false,
        Some(name) if OTHER_HOST_VFSES.contains(&name) => {
            return Err(unsupported_uri_option("vfs", name));
        }
        Some(name) => return Err(uri_error(format!("no such vfs: {name}"))),
    };
    Ok(UriQuery {
        access,
        memory,
        shared_cache,
        memdb,
        immutable: immutable.unwrap_or(false),
        readonly_shm: readonly_shm.unwrap_or(false),
    })
}

/// Which database `name` means under `options`, on the VFS `vfs_name`.
fn resolve_name<'a>(
    name: &'a str,
    options: OpenOptions,
    vfs_name: &str,
) -> Result<ResolvedName<'a>> {
    if name.as_bytes().contains(&0) {
        return Err(uri_error("NUL byte in database filename"));
    }
    let Some(mut uri) = name.strip_prefix("file:").filter(|_| options.uri) else {
        return Ok(ResolvedName {
            // SQLite shares a memory database only when a URI names it.
            location: if name.is_empty() || name == ":memory:" || options.memory {
                Location::PrivateMemory
            } else {
                Location::File(Cow::Borrowed(name))
            },
            access: options.access,
            immutable: false,
            readonly_shm: false,
        });
    };

    // Authority is not percent-decoded. Only the empty authority and literal
    // localhost are supported, not remote hosts or alternate UNC namespaces.
    if let Some(authority_and_path) = uri.strip_prefix("//") {
        let end = authority_and_path
            .find('/')
            .unwrap_or(authority_and_path.len());
        let authority = &authority_and_path[..end];
        if !authority.is_empty() && authority != "localhost" {
            return Err(uri_error(format!("invalid uri authority: {authority}")));
        }
        uri = &authority_and_path[end..];
    }
    let without_fragment = uri.split_once('#').map_or(uri, |(head, _)| head);
    let (raw_path, query) = without_fragment
        .split_once('?')
        .unwrap_or((without_fragment, ""));
    let path = decode_uri_component(raw_path)?;
    let query = resolve_uri_query(query, options, vfs_name)?;
    let location = if query.memdb && !query.memory {
        // This VFS shares the names that look like an absolute path.
        if path.len() > 1 && path.starts_with(['/', '\\']) {
            Location::SharedMemory(SharedMemoryName::Memdb(path.into_owned()))
        } else {
            Location::PrivateMemory
        }
    } else if path.is_empty() {
        // A private database that ends with the connection.
        Location::PrivateMemory
    } else if query.memory || path == ":memory:" {
        if query.shared_cache {
            Location::SharedMemory(SharedMemoryName::SharedCache(path.into_owned()))
        } else {
            Location::PrivateMemory
        }
    } else {
        Location::File(without_drive_prefix(path))
    };
    Ok(ResolvedName {
        // Neither option means anything for a database in memory.
        immutable: query.immutable && matches!(location, Location::File(_)),
        readonly_shm: query.readonly_shm && matches!(location, Location::File(_)),
        location,
        // `mode=memory` takes the place of the caller's access: it makes an
        // empty database, which nobody could use without writing it. The flag
        // does not.
        access: if query.memory && !options.memory {
            OpenAccess::ReadWriteCreate
        } else {
            query.access
        },
    })
}

/// On Windows, the path of `file:///C:/x` is `C:/x`.
#[cfg_attr(not(windows), allow(clippy::missing_const_for_fn))]
fn without_drive_prefix(path: Cow<'_, str>) -> Cow<'_, str> {
    #[cfg(windows)]
    if let [b'/', drive, b':', b'/', ..] = path.as_bytes()
        && drive.is_ascii_alphabetic()
    {
        return Cow::Owned(path[1..].to_owned());
    }
    path
}

/// bd-tv006: whether stock reads the database at `path` in WAL mode: its
/// header's read version (byte 19) is 2 (`lockBtree`), or a `-wal` sidecar
/// exists beside a non-empty database file (`pagerOpenWalIfPresent`). A file
/// that does not exist or cannot be read is not.
fn opens_in_wal_mode(path: &str) -> bool {
    use std::io::Read as _;
    let Ok(mut file) = std::fs::File::open(path) else {
        return false;
    };
    let mut header = [0_u8; 20];
    if file.read_exact(&mut header).is_ok() && header[19] == 2 {
        return true;
    }
    file.metadata().is_ok_and(|metadata| metadata.len() > 0)
        && Path::new(&format!("{path}-wal")).exists()
}

/// VFS-routed equivalent of [`opens_in_wal_mode`] for caller-provided VFSes:
/// inspects the database header and `-wal` companion strictly through `vfs`,
/// never touching the host filesystem.
async fn opens_in_wal_mode_in_vfs(path: &str, vfs: &DynVfs, cx: &Cx) -> bool {
    let Ok(resolved) = vfs.full_pathname(cx, Path::new(path)) else {
        return false;
    };
    let flags = VfsOpenFlags::READONLY | VfsOpenFlags::MAIN_DB;
    let Ok((mut file, _)) = vfs.open(cx, Some(&resolved), flags) else {
        return false;
    };
    let mut header = [0_u8; 20];
    let read_ok = file.read(cx, &mut header, 0).await.is_ok_and(|n| n >= 20);
    let file_non_empty = file.file_size(cx).is_ok_and(|len| len > 0);
    let _ = file.close(cx);
    if read_ok && header[19] == 2 {
        return true;
    }
    let mut wal_path = resolved.into_os_string();
    wal_path.push("-wal");
    file_non_empty
        && vfs
            .access(cx, Path::new(&wal_path), AccessFlags::EXISTS)
            .unwrap_or(false)
}

impl Connection {
    /// Open the database that `sqlite3_open_v2` opens for `name` and `options`.
    ///
    /// Where [`OpenOptions::uri`] allows them, local `file:` URIs are resolved
    /// before anything is opened. `mode=ro` never takes a writable path,
    /// `mode=rw` never creates a missing file, and `mode=memory` never uses
    /// disk. Percent escapes, query delimiters, literal '+', and fragments
    /// follow SQLite's rules.
    ///
    /// `file:NAME?mode=memory&cache=shared` and `file:/NAME?vfs=memdb` name a
    /// memory database that every connection of this process shares which
    /// gives the same name. It is gone when the last of them closes. Its
    /// readers and writers do not block each other, as on a file.
    ///
    /// # Errors
    ///
    /// Besides the errors of opening a file: SQLite's messages for a malformed
    /// URI or an access mode wider than `options` allows, and
    /// [`FrankenError::NotImplemented`] for options with no counterpart here,
    /// such as `nolock=1` or `modeof`.
    pub async fn open_with_options_and_env(
        name: &str,
        options: OpenOptions,
        env: ConnectionEnv,
    ) -> Result<Self> {
        let resolved = resolve_name(name, options, HOST_VFS)?;
        Self::open_resolved(resolved, options, None, env).await
    }

    /// [`Self::open_with_options_and_env`] with all file, journal, WAL,
    /// temp-file, and recovery operations routed through `vfs`. A name that
    /// means a memory database is refused rather than silently switching away
    /// from the caller-provided VFS.
    pub async fn open_with_vfs_options_and_env<V>(
        name: &str,
        vfs: V,
        options: OpenOptions,
        env: ConnectionEnv,
    ) -> Result<Self>
    where
        V: Vfs + 'static,
        V::File: 'static,
    {
        let vfs = DynVfs::new(vfs);
        let resolved = resolve_name(name, options, vfs.name())?;
        if !matches!(resolved.location, Location::File(_)) {
            return Err(FrankenError::NotImplemented(
                "a memory database is not supported with a caller-provided VFS".to_owned(),
            ));
        }
        Self::open_resolved(resolved, options, Some(vfs), env).await
    }

    /// Open the database that `ATTACH name` adds to this connection.
    pub(super) async fn open_attached(&self, name: &str, env: ConnectionEnv) -> Result<Self> {
        let vfs = self.caller_vfs();
        let opened = if let Some(options) = env.open_options {
            let vfs_name = vfs.as_ref().map_or(HOST_VFS, Vfs::name);
            let resolved = resolve_name(name, options, vfs_name).map_err(|error| match error {
                // SQLite's `ATTACH` reports the text of these alone.
                FrankenError::FunctionResultCode { message, .. } => uri_error(message),
                error => error,
            })?;
            Box::pin(Self::open_resolved(resolved, options, vfs, env)).await
        } else {
            // Opened by a path alone, this connection reads names as paths. A
            // read-only one attaches read-only, so that a write surfaces as
            // `ReadOnly` rather than changing a file it was never given.
            let resolved = ResolvedName {
                location: if name.is_empty() || name == ":memory:" {
                    Location::PrivateMemory
                } else {
                    Location::File(Cow::Borrowed(name))
                },
                access: if self.pager.is_readonly() {
                    OpenAccess::ReadOnly
                } else {
                    OpenAccess::ReadWriteCreate
                },
                immutable: false,
                readonly_shm: false,
            };
            Box::pin(Self::open_location(resolved, vfs, env)).await
        };
        opened.map_err(|error| match error {
            FrankenError::CannotOpen { .. } | FrankenError::DatabaseNotFound { .. } => {
                FrankenError::FunctionResultCode {
                    code: ErrorCode::CantOpen as i32,
                    message: format!("unable to open database: {name}"),
                }
            }
            FrankenError::FunctionResultCode {
                code: CANTOPEN_SYMLINK,
                ..
            } => FrankenError::FunctionResultCode {
                code: CANTOPEN_SYMLINK,
                message: format!("unable to open database: {name}"),
            },
            error => error,
        })
    }

    /// Another connection to this one's database file, which can only read.
    pub(super) async fn open_reader_beside(&self) -> Result<Self> {
        let itself = ResolvedName {
            location: Location::File(Cow::Borrowed(&self.path)),
            access: OpenAccess::ReadOnly,
            immutable: false,
            readonly_shm: false,
        };
        Box::pin(Self::open_location(
            itself,
            self.caller_vfs(),
            self.attach_env.clone(),
        ))
        .await
    }

    async fn open_resolved(
        resolved: ResolvedName<'_>,
        options: OpenOptions,
        vfs: Option<DynVfs>,
        mut env: ConnectionEnv,
    ) -> Result<Self> {
        if options.no_follow
            && let Location::File(path) = &resolved.location
        {
            if vfs.is_some() {
                return Err(FrankenError::NotImplemented(
                    "a caller-provided VFS cannot tell symbolic links".to_owned(),
                ));
            }
            refuse_symbolic_link(path)?;
        }
        env.open_options = Some(options);
        env.readonly_shm = resolved.readonly_shm;
        Self::open_location(resolved, vfs, env).await
    }

    async fn open_location(
        resolved: ResolvedName<'_>,
        vfs: Option<DynVfs>,
        mut env: ConnectionEnv,
    ) -> Result<Self> {
        env.shared_memory = matches!(resolved.location, Location::SharedMemory(_));
        match &resolved.location {
            Location::File(path) => Box::pin(Self::open_file(path, &resolved, vfs, env)).await,
            Location::PrivateMemory if resolved.access == OpenAccess::ReadOnly => {
                Box::pin(Self::open_schema_only_with_env(":memory:", env)).await
            }
            Location::PrivateMemory => Box::pin(Self::open_with_env(":memory:", env)).await,
            Location::SharedMemory(name) => {
                Box::pin(Self::open_shared_memory(name, resolved.access, env)).await
            }
        }
    }

    async fn open_file(
        path: &str,
        resolved: &ResolvedName<'_>,
        vfs: Option<DynVfs>,
        env: ConnectionEnv,
    ) -> Result<Self> {
        // Stock always opens an immutable file read-only, whatever the mode.
        if resolved.immutable {
            return match vfs {
                Some(vfs) => Box::pin(Self::open_immutable_with_vfs_and_env(path, vfs, env)).await,
                None => Box::pin(Self::open_immutable_with_env(path, env)).await,
            };
        }
        // bd-tv006 / bd-cf0be: stock honours `readonly_shm=1` on a read-write
        // connection too. Its unix VFS opens the `-shm` read-only whatever the
        // connection's mode, so over a WAL database it reads (through a
        // private index when no peer is attached), every write answers
        // SQLITE_READONLY and nothing is written; a missing `-shm` answers
        // SQLITE_CANTOPEN. A rollback-journal database never maps the `-shm`
        // and reads and writes as usual, UNLESS another connection later
        // switches that database to WAL mode, in which case `readonly_shm=1`
        // must still bind the connection (bd-cf0be). `env` carries it into the
        // rollback-journal open too so runtime WAL adoption honours it.
        let shm_forbids_writes = resolved.readonly_shm
            && match &vfs {
                Some(vfs) => opens_in_wal_mode_in_vfs(path, vfs, &env.bootstrap_cx()).await,
                None => opens_in_wal_mode(path),
            };
        let access = if shm_forbids_writes {
            OpenAccess::ReadOnly
        } else {
            resolved.access
        };
        match (access, vfs) {
            (OpenAccess::ReadOnly, None) => {
                Box::pin(Self::open_schema_only_with_env(path, env)).await
            }
            (OpenAccess::ReadOnly, Some(vfs)) => {
                Box::pin(Self::open_schema_only_with_vfs_and_env(path, vfs, env)).await
            }
            (OpenAccess::ReadWrite, None) => {
                Box::pin(Self::open_existing_with_env(path, env)).await
            }
            (OpenAccess::ReadWrite, Some(vfs)) => {
                Box::pin(Self::open_existing_with_vfs_and_env(path, vfs, env)).await
            }
            (OpenAccess::ReadWriteCreate, None) => Box::pin(Self::open_with_env(path, env)).await,
            (OpenAccess::ReadWriteCreate, Some(vfs)) => {
                Box::pin(Self::open_with_vfs_and_env(path, vfs, env)).await
            }
        }
    }

    async fn open_shared_memory(
        name: &SharedMemoryName,
        access: OpenAccess,
        env: ConnectionEnv,
    ) -> Result<Self> {
        let (vfs, creation) = name.storage(env.memory_vfs_config.unwrap_or_default());
        let path = name.uri();
        let cx = env.bootstrap_cx();
        let claim =
            retry_busy_connection_bootstrap(&cx, || std::future::ready(creation.claim())).await?;
        if let Some(claim) = claim {
            let conn = Box::pin(Self::open_with_vfs_and_env(
                path.as_str(),
                vfs.clone(),
                env.clone(),
            ))
            .await?;
            claim.finish();
            if access != OpenAccess::ReadOnly {
                return Ok(conn);
            }
            Box::pin(conn.close()).await?;
        }
        if access == OpenAccess::ReadOnly {
            Box::pin(Self::open_schema_only_with_vfs_and_env(path, vfs, env)).await
        } else {
            Box::pin(Self::open_with_vfs_and_env(path, vfs, env)).await
        }
    }

    /// Whether this is a memory database that other connections can open too.
    pub(super) const fn is_shared_memory(&self) -> bool {
        self.attach_env.shared_memory
    }

    /// The VFS the application provided for its files. A shared memory
    /// database has one as well, but for itself alone.
    pub(super) fn caller_vfs(&self) -> Option<DynVfs> {
        if self.is_shared_memory() {
            None
        } else {
            self.pager.custom_vfs()
        }
    }

    /// The file of the main database as `PRAGMA database_list` shows it: empty
    /// for a database in memory.
    #[must_use]
    pub fn database_file(&self) -> &str {
        if self.is_shared_memory() || self.path.eq_ignore_ascii_case(":memory:") {
            ""
        } else {
            &self.path
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const URI: OpenOptions = OpenOptions {
        access: OpenAccess::ReadWriteCreate,
        uri: true,
        shared_cache: false,
        memory: false,
        no_follow: false,
    };

    fn with_access(access: OpenAccess) -> OpenOptions {
        OpenOptions { access, ..URI }
    }

    fn resolve(name: &str) -> Result<ResolvedName<'_>> {
        resolve_name(name, URI, HOST_VFS)
    }

    fn file(path: &str) -> Location<'_> {
        Location::File(Cow::Borrowed(path))
    }

    fn shared(name: &str) -> Location<'static> {
        Location::SharedMemory(SharedMemoryName::SharedCache(name.to_owned()))
    }

    fn memdb(name: &str) -> Location<'static> {
        Location::SharedMemory(SharedMemoryName::Memdb(name.to_owned()))
    }

    #[test]
    fn uri_paths_are_decoded_after_delimiters_and_only_once() {
        for (uri, expected) in [
            ("file:data.db", "data.db"),
            ("file:/tmp/data.db", "/tmp/data.db"),
            ("file:///tmp/data.db", "/tmp/data.db"),
            ("file://localhost/tmp/data.db", "/tmp/data.db"),
            (
                "file:data%20+%23%3F%26%3D.db?mode=ro#ignored",
                "data +#?&=.db",
            ),
            ("file:caf%C3%A9.db", "café.db"),
            ("file:escaped%253F.db", "escaped%3F.db"),
            ("file:literal%oops%.db", "literal%oops%.db"),
            ("file:a.db#?mode=ro", "a.db"),
            ("file:a%00zz.db", "a"),
        ] {
            assert_eq!(resolve(uri).unwrap().location, file(expected), "{uri}");
        }
        assert_eq!(
            resolve("file:a.db#?mode=ro").unwrap().access,
            OpenAccess::ReadWriteCreate,
        );
        assert!(matches!(
            decode_uri_component("no allocation+needed").unwrap(),
            Cow::Borrowed(_)
        ));
    }

    #[test]
    fn ordinary_filenames_and_disabled_uri_flag_are_literal() {
        for path in [
            "ordinary?mode=ro#x",
            "FILE:a.db?mode=ro",
            "https:db?mode=ro",
        ] {
            let resolved = resolve(path).unwrap();
            assert_eq!(resolved.location, file(path));
            assert_eq!(resolved.access, OpenAccess::ReadWriteCreate);
        }
        let path = "file:literal%20.db?mode=ro&immutable=1";
        let resolved = resolve_name(path, OpenOptions { uri: false, ..URI }, HOST_VFS).unwrap();
        assert_eq!(resolved.location, file(path));
        assert_eq!(resolved.access, OpenAccess::ReadWriteCreate);
        assert!(!resolved.immutable);
    }

    #[test]
    fn uri_modes_narrow_the_callers_flags() {
        for (access, allowed) in [
            (OpenAccess::ReadOnly, [true, false, false]),
            (OpenAccess::ReadWrite, [true, true, false]),
            (OpenAccess::ReadWriteCreate, [true, true, true]),
        ] {
            for ((mode, expected), allowed) in [
                ("ro", OpenAccess::ReadOnly),
                ("rw", OpenAccess::ReadWrite),
                ("rwc", OpenAccess::ReadWriteCreate),
            ]
            .into_iter()
            .zip(allowed)
            {
                let uri = format!("file:a.db?mode={mode}");
                let result = resolve_name(&uri, with_access(access), HOST_VFS);
                if allowed {
                    assert_eq!(result.unwrap().access, expected);
                } else {
                    let error = result.unwrap_err();
                    assert_eq!(error.extended_error_code(), ErrorCode::Perm as i32);
                    assert_eq!(
                        error.to_string(),
                        format!("access mode not allowed: {mode}")
                    );
                }
            }
        }
    }

    /// As in SQLite, `mode=memory` leaves the caller's access behind. SQLite
    /// also lets a `mode` after it ask for more than the caller had; this
    /// engine does not.
    #[test]
    fn repeated_modes_cannot_launder_a_read_only_or_no_create_request() {
        for query in [
            "mode=ro&mode=rw",
            "mode=rw&mode=rwc",
            "mode=ro&mode=memory&mode=rw",
            "mode=rw&mode=memory&mode=rwc",
        ] {
            assert!(resolve(&format!("file:a.db?{query}")).is_err(), "{query}");
        }
        assert_eq!(
            resolve("file:a.db?mode=rwc&mode=rw&mode=ro")
                .unwrap()
                .access,
            OpenAccess::ReadOnly
        );
        assert!(
            resolve_name(
                "file:a.db?mode=memory&mode=rwc",
                with_access(OpenAccess::ReadWrite),
                HOST_VFS,
            )
            .is_err()
        );
        for access in [OpenAccess::ReadOnly, OpenAccess::ReadWrite] {
            let resolved =
                resolve_name("file:a.db?mode=memory", with_access(access), HOST_VFS).unwrap();
            assert_eq!(resolved.location, Location::PrivateMemory);
            assert_eq!(resolved.access, OpenAccess::ReadWriteCreate);
        }
    }

    #[test]
    fn uri_query_decoding_preserves_literal_plus_and_case() {
        let resolved = resolve("file:a.db?mo%64e=%72o&cache=pr%69vate").unwrap();
        assert_eq!(resolved.access, OpenAccess::ReadOnly);
        // `%00` ends the value.
        assert_eq!(
            resolve("file:a.db?mode=ro%00rwc").unwrap().access,
            OpenAccess::ReadOnly
        );
        for (query, message) in [
            ("mode=+ro", "no such access mode: +ro"),
            ("mode=RO", "no such access mode: RO"),
            ("mode", "no such access mode: "),
            ("mo%00de=ro&mode=readonly", "no such access mode: readonly"),
            ("cache=PRIVATE", "no such cache mode: PRIVATE"),
            ("cache=", "no such cache mode: "),
            ("vfs=nosuch", "no such vfs: nosuch"),
            ("vfs=", "no such vfs: "),
            ("vfs=nosuch&mode=zz", "no such access mode: zz"),
        ] {
            let error = resolve(&format!("file:a.db?{query}")).unwrap_err();
            assert_eq!(error.to_string(), message, "{query}");
            assert_eq!(error.extended_error_code(), ErrorCode::Error as i32);
        }
        let resolved = resolve("file:a.db?MODE=ro&custom=a%26mode%3Dro").unwrap();
        assert_eq!(resolved.access, OpenAccess::ReadWriteCreate);
        assert_eq!(resolved.location, file("a.db"));
    }

    #[test]
    fn uri_rejects_remote_authorities_and_undecodable_names() {
        for (uri, authority) in [
            ("file://remote/tmp/a.db", "remote"),
            ("file://LOCALHOST/tmp/a.db", "LOCALHOST"),
            ("file://local%68ost/tmp/a.db", "local%68ost"),
            ("file://localhost?mode=memory", "localhost?mode=memory"),
        ] {
            assert_eq!(
                resolve(uri).unwrap_err().to_string(),
                format!("invalid uri authority: {authority}")
            );
        }
        for uri in ["file:%ff.db", "file:a.db?mode=%ff", "file:a\0.db", "a\0b"] {
            assert!(resolve(uri).is_err(), "{uri:?}");
        }
    }

    /// bd-j2dtf: it resolves read-only whatever mode says, the first immutable
    /// parameter decides (stock's sqlite3_uri_parameter), and its value is read
    /// like sqlite3GetBoolean reads it.
    #[test]
    fn uri_immutable_resolves_as_stock_reads_the_parameter() {
        for (query, immutable) in [
            ("immutable=1", true),
            ("immutable=TRUE", true),
            ("immutable=yes", true),
            ("immutable=On", true),
            ("immutable=2", true),
            ("immutable=1&immutable=0", true),
            ("immutable=0&immutable=1", false),
            ("immutable=0", false),
            ("immutable=off", false),
            ("immutable=", false),
            ("immutable=maybe", false),
            ("immutable=0x1", false),
            ("mode=rwc&immutable=1", true),
        ] {
            let uri = format!("file:a.db?{query}");
            let resolved = resolve(&uri).unwrap();
            assert_eq!(resolved.immutable, immutable, "{query}");
            assert_eq!(resolved.location, file("a.db"), "{query}");
        }
        // It says nothing about a database in memory.
        let resolved = resolve("file:a.db?mode=memory&immutable=1&readonly_shm=1").unwrap();
        assert_eq!(resolved.location, Location::PrivateMemory);
        assert!(!resolved.immutable && !resolved.readonly_shm);
    }

    #[test]
    fn a_locking_request_without_counterpart_is_refused() {
        let other_vfs = format!("vfs={}", OTHER_HOST_VFSES[0]);
        for query in [
            "nolock=1",
            "nolock=yes",
            "modeof=owner.db",
            "psow=0",
            "psow=off",
            other_vfs.as_str(),
        ] {
            assert!(
                matches!(
                    resolve(&format!("file:a.db?{query}")),
                    Err(FrankenError::NotImplemented(_))
                ),
                "{query}"
            );
        }
        let host_vfs = format!("vfs={HOST_VFS}");
        let host_vfs_last = format!("vfs=nosuch&vfs={HOST_VFS}");
        for query in [
            "immutable=0&nolock=0",
            "immutable=off&nolock=false",
            "immutable=&nolock=NO",
            "nolock=0&nolock=1",
            "psow=1",
            "psow=",
            "cache=shared",
            host_vfs.as_str(),
            host_vfs_last.as_str(),
        ] {
            let uri = format!("file:a.db?{query}");
            assert_eq!(resolve(&uri).unwrap().location, file("a.db"), "{query}");
        }
        // A caller's own VFS goes by its own name.
        assert!(resolve_name("file:a.db?vfs=mine", URI, "mine").is_ok());
        assert!(resolve_name(&format!("file:a.db?{host_vfs}"), URI, "mine").is_err());
    }

    #[test]
    fn a_memory_database_is_shared_by_its_name_when_the_uri_asks() {
        for (uri, expected) in [
            ("", Location::PrivateMemory),
            (":memory:", Location::PrivateMemory),
            ("file:", Location::PrivateMemory),
            ("file://localhost", Location::PrivateMemory),
            ("file:?mode=rwc", Location::PrivateMemory),
            ("file:?mode=memory&cache=shared", Location::PrivateMemory),
            ("file::memory:", Location::PrivateMemory),
            ("file:m?mode=memory", Location::PrivateMemory),
            ("file:m?mode=memory&cache=private", Location::PrivateMemory),
            ("file:m?mode=memory&cache=shared", shared("m")),
            ("file:/m?cache=shared&mode=memory", shared("/m")),
            ("file::memory:?cache=shared", shared(":memory:")),
            ("file:m?mode=memory&cache=shared&vfs=memdb", shared("m")),
            ("file:m?vfs=memdb", Location::PrivateMemory),
            ("file:/?vfs=memdb", Location::PrivateMemory),
            ("file:/m?vfs=memdb", memdb("/m")),
            ("file:///m?vfs=memdb", memdb("/m")),
            ("file:m?cache=shared", file("m")),
        ] {
            assert_eq!(resolve(uri).unwrap().location, expected, "{uri}");
        }
        let always = OpenOptions {
            shared_cache: true,
            ..URI
        };
        for (name, expected) in [
            // The flag alone does not share what no URI names.
            (":memory:", Location::PrivateMemory),
            ("", Location::PrivateMemory),
            ("file:m?mode=memory", shared("m")),
            ("file:m?mode=memory&cache=private", Location::PrivateMemory),
        ] {
            assert_eq!(
                resolve_name(name, always, HOST_VFS).unwrap().location,
                expected,
                "{name}"
            );
        }
        let in_memory = OpenOptions {
            memory: true,
            ..URI
        };
        for (name, expected) in [
            ("m", Location::PrivateMemory),
            ("file:m", Location::PrivateMemory),
            ("file:m?cache=shared", shared("m")),
            ("file:m?mode=rwc", file("m")),
        ] {
            assert_eq!(
                resolve_name(name, in_memory, HOST_VFS).unwrap().location,
                expected,
                "{name}"
            );
        }
    }

    #[test]
    fn the_uri_of_a_shared_memory_database_names_it_again() {
        for name in ["m", "/m", "//m", ":memory:", "50%25 a?b#c&d=é"] {
            for database in [
                SharedMemoryName::SharedCache(name.to_owned()),
                SharedMemoryName::Memdb(format!("/{name}")),
            ] {
                let uri = database.uri();
                assert_eq!(
                    resolve(&uri).unwrap().location,
                    Location::SharedMemory(database),
                    "{uri}"
                );
            }
        }
    }

    #[test]
    fn one_connection_at_a_time_creates_a_shared_memory_database() {
        let creation = Creation::default();
        let claim = creation.claim().unwrap().expect("it is missing");
        assert!(matches!(creation.claim(), Err(FrankenError::Busy)));
        drop(claim);
        let claim = creation.claim().unwrap().expect("the creation failed");
        claim.finish();
        assert!(creation.claim().unwrap().is_none());
    }

    #[test]
    fn a_shared_memory_database_lives_as_long_as_its_users() {
        let name = SharedMemoryName::SharedCache("database_name::tests::lifetime".to_owned());
        let (first, _) = name.storage(MemoryVfsConfig::default());
        let (second, _) = name.storage(MemoryVfsConfig::default());
        let scope = first.scope_id();
        assert_eq!(second.scope_id(), scope);
        drop(first);
        assert_eq!(name.storage(MemoryVfsConfig::default()).0.scope_id(), scope);
        drop(second);
        assert_ne!(name.storage(MemoryVfsConfig::default()).0.scope_id(), scope);
    }

    #[cfg(windows)]
    #[test]
    fn windows_uri_drive_prefix_is_not_a_top_level_directory() {
        assert_eq!(
            resolve("file:///C:/dir/data.db?mode=rw").unwrap().location,
            file("C:/dir/data.db"),
        );
        assert_eq!(
            resolve("file:/not-a-drive/a.db").unwrap().location,
            file("/not-a-drive/a.db")
        );
    }
}
