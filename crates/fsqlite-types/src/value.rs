use std::borrow::Cow;
use std::cell::RefCell;
use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, OnceLock};

use memchr::{memchr, memchr2, memmem};

use crate::{StorageClass, StrictColumnType, StrictTypeError, TextEncoding, TypeAffinity};

// ============================================================================
// Thread-Local Value Slab Allocator
// ============================================================================

/// Maximum number of values to keep in the thread-local pool.
///
/// 256 is chosen as a balance: large enough to cover typical row batch sizes,
/// small enough to avoid unbounded memory retention per thread.
const VALUE_POOL_CAP: usize = 256;

thread_local! {
    /// Thread-local pool of reusable `SqliteValue` objects.
    ///
    /// During hot-path execution (MakeRecord, Column decode), values are
    /// acquired from this pool instead of allocating fresh, then returned
    /// when the register is overwritten or the row changes.
    static VALUE_POOL: RefCell<Vec<SqliteValue>> = const { RefCell::new(Vec::new()) };
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct ValuePoolStats {
    slab_alloc_count: usize,
    slab_return_count: usize,
    global_alloc_fallback_count: usize,
    slab_high_water_mark: usize,
}

#[cfg(test)]
impl ValuePoolStats {
    const fn new() -> Self {
        Self {
            slab_alloc_count: 0,
            slab_return_count: 0,
            global_alloc_fallback_count: 0,
            slab_high_water_mark: 0,
        }
    }
}

#[cfg(test)]
thread_local! {
    static VALUE_POOL_TEST_STATS: RefCell<ValuePoolStats> =
        const { RefCell::new(ValuePoolStats::new()) };
}

#[cfg(test)]
fn reset_value_pool_test_stats() {
    VALUE_POOL_TEST_STATS.with(|stats| *stats.borrow_mut() = ValuePoolStats::new());
}

#[cfg(test)]
fn value_pool_test_stats_snapshot() -> ValuePoolStats {
    VALUE_POOL_TEST_STATS.with(|stats| *stats.borrow())
}

#[cfg(test)]
fn record_value_pool_acquire(hit: bool) {
    VALUE_POOL_TEST_STATS.with(|stats| {
        let mut stats = stats.borrow_mut();
        if hit {
            stats.slab_alloc_count += 1;
        } else {
            stats.global_alloc_fallback_count += 1;
        }
    });
}

#[cfg(test)]
fn record_value_pool_return(pool_len: usize) {
    VALUE_POOL_TEST_STATS.with(|stats| {
        let mut stats = stats.borrow_mut();
        stats.slab_return_count += 1;
        stats.slab_high_water_mark = stats.slab_high_water_mark.max(pool_len);
    });
}

/// Acquire a value from the thread-local pool, if available.
///
/// Returns `Some(value)` if a pooled value was available, `None` otherwise.
/// The returned value may contain stale data and should be overwritten
/// with the desired variant before use.
///
/// # Example
/// ```ignore
/// let value = pool_acquire().unwrap_or(SqliteValue::Null);
/// // Overwrite with actual data
/// value = SqliteValue::Integer(42);
/// ```
#[inline]
pub fn pool_acquire() -> Option<SqliteValue> {
    let value = VALUE_POOL.with(|pool| pool.borrow_mut().pop());
    #[cfg(test)]
    record_value_pool_acquire(value.is_some());
    value
}

/// Return a value to the thread-local pool for reuse.
///
/// Values are only pooled if the pool has capacity (max 256 entries).
/// Excess values are dropped normally, preventing unbounded memory growth.
///
/// For best effect, return values just before they would be dropped,
/// allowing future `pool_acquire` calls to skip allocation.
#[inline]
pub fn pool_return(value: SqliteValue) {
    VALUE_POOL.with(|pool| {
        let mut pool = pool.borrow_mut();
        if pool.len() < VALUE_POOL_CAP {
            pool.push(value);
            #[cfg(test)]
            record_value_pool_return(pool.len());
        }
        // If pool is full, value is dropped normally
    });
}

/// Return a heap-carrying value to the thread-local pool when preserving its
/// backing allocation is likely to pay off on the next decode/write.
#[inline]
pub fn pool_return_reusable(value: SqliteValue) {
    if value_preserves_reusable_heap_storage(&value) {
        pool_return(value);
    }
}

/// Clear the thread-local value pool.
///
/// Use this to release memory when a thread's workload is complete,
/// or in test teardown to ensure deterministic behavior.
#[inline]
pub fn pool_clear() {
    VALUE_POOL.with(|pool| pool.borrow_mut().clear());
}

/// Returns the current number of values in the thread-local pool.
///
/// Useful for testing and diagnostics.
#[inline]
pub fn pool_len() -> usize {
    VALUE_POOL.with(|pool| pool.borrow().len())
}

#[inline]
fn value_preserves_reusable_heap_storage(value: &SqliteValue) -> bool {
    match value {
        SqliteValue::Text(text) => matches!(&text.repr, SmallTextRepr::HeapOwned { .. }),
        SqliteValue::Blob(bytes) => Arc::strong_count(bytes) == 1,
        _ => false,
    }
}

/// Maximum inline string length for `SmallText`.
///
/// Strings up to this length are stored inline (on the stack/in the struct)
/// without heap allocation. Longer strings fall back to `Arc<str>`.
///
/// 23 bytes inline + 1 byte for length/tag = 24 bytes total, which aligns
/// with common cache line fractions and matches Arc<str>'s pointer size.
const SMALL_TEXT_INLINE_CAP: usize = 23;

/// Length of the longest `i64` in decimal, `i64::MIN` with its sign.
pub const I64_DECIMAL_MAX_LEN: usize = 20;

/// An upper bound on the bytes any INTEGER or REAL renders to as text
/// (`-9223372036854775808` is 20; a REAL such as `-1.23456789012345e-308`
/// is at most 24).
const NUMBER_TEXT_MAX_LEN: u64 = 32;

/// `value` in decimal, with a leading `-` when negative: the bytes
/// `i64::to_string` produces, written at the end of `digits`.
#[inline]
pub fn write_i64_decimal(value: i64, digits: &mut [u8; I64_DECIMAL_MAX_LEN]) -> &[u8] {
    let mut rest = value.unsigned_abs();
    let mut start = I64_DECIMAL_MAX_LEN;
    loop {
        start -= 1;
        // `rest % 10` is a single digit.
        #[allow(clippy::cast_possible_truncation)]
        let digit = (rest % 10) as u8;
        digits[start] = b'0' + digit;
        rest /= 10;
        if rest == 0 {
            break;
        }
    }
    if value < 0 {
        start -= 1;
        digits[start] = b'-';
    }
    &digits[start..]
}

/// SQLITE_TOOBIG when the text renderings of `parts` plus `extra` bytes
/// exceed [`MAX_LENGTH`](crate::limits::MAX_LENGTH).
///
/// This is the result-length test of a builder that joins its inputs (`||`,
/// concat(), concat_ws()), made before the result is allocated. A number is
/// rendered only when the [bound](SqliteValue::rendered_text_len_bound) of all
/// parts is past the limit, so ordinary calls measure nothing.
///
/// # Errors
///
/// [`FrankenError::TooBig`](fsqlite_error::FrankenError::TooBig) past the
/// limit.
pub fn check_rendered_length<'a, I>(parts: I, extra: u64) -> fsqlite_error::Result<()>
where
    I: Iterator<Item = &'a SqliteValue> + Clone,
{
    let bound: u64 = parts
        .clone()
        .map(SqliteValue::rendered_text_len_bound)
        .sum();
    if bound + extra <= u64::from(crate::limits::MAX_LENGTH) {
        return Ok(());
    }
    let exact: u64 = parts.map(SqliteValue::rendered_text_len).sum();
    crate::limits::check_max_length(exact + extra)
}

#[cfg(feature = "bench-internals")]
static SMALL_TEXT_DIRECT_TRAITS_FOR_BENCH: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(feature = "bench-internals")]
static SMALL_TEXT_DIRECT_TRAIT_HITS_FOR_BENCH: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Select the historical direct-byte `SmallText` trait candidate.
#[cfg(feature = "bench-internals")]
#[doc(hidden)]
pub fn set_small_text_direct_traits_for_bench(enabled: bool) {
    SMALL_TEXT_DIRECT_TRAITS_FOR_BENCH.store(enabled, std::sync::atomic::Ordering::Relaxed);
}

/// Reset the exact trait-call counter for the direct-byte candidate.
#[cfg(feature = "bench-internals")]
#[doc(hidden)]
pub fn reset_small_text_direct_trait_hits_for_bench() {
    SMALL_TEXT_DIRECT_TRAIT_HITS_FOR_BENCH.store(0, std::sync::atomic::Ordering::Relaxed);
}

/// Return the exact number of candidate direct-byte trait calls.
#[cfg(feature = "bench-internals")]
#[doc(hidden)]
#[must_use]
pub fn small_text_direct_trait_hits_for_bench() -> u64 {
    SMALL_TEXT_DIRECT_TRAIT_HITS_FOR_BENCH.load(std::sync::atomic::Ordering::Relaxed)
}

/// A small-string-optimized SQLite TEXT value.
///
/// Stores strings ≤ 23 bytes inline without heap allocation. Longer strings
/// stay owned until the first clone, then lazily promote to `Arc<str>` for
/// shared O(1) cloning. SQLite also permits TEXT values whose byte payload is
/// not valid UTF-8; those use a byte-preserving raw representation plus a
/// cached lossy view for Rust APIs that require `&str`.
pub struct SmallText {
    /// Representation: either inline bytes or a lazily shared heap string.
    repr: SmallTextRepr,
}

/// Internal representation for SmallText.
enum SmallTextRepr {
    /// Inline storage: length followed by up to 23 UTF-8 bytes.
    Inline {
        len: u8,
        buf: [u8; SMALL_TEXT_INLINE_CAP],
    },
    /// Heap storage before the first clone.
    ///
    /// The `Arc<str>` is materialized lazily on demand so a single-owner value
    /// pays no refcount cost until it is actually shared.
    HeapOwned {
        text: String,
        shared: OnceLock<Arc<str>>,
    },
    /// Heap storage after the text has been shared.
    HeapShared(Arc<str>),
    /// Byte-preserving storage for SQLite TEXT that is not valid UTF-8.
    ///
    /// `lossy` exists only to satisfy Rust-facing string APIs. Storage,
    /// equality, ordering, hashing, and CAST-to-BLOB use `bytes`.
    Raw { bytes: Arc<[u8]>, lossy: Arc<str> },
    /// UTF-16 whose code units cannot be recovered from its UTF-8 projection.
    RawUtf16(Arc<RawUtf16>),
}

struct RawUtf16 {
    bytes: Box<[u8]>,
    encoding: TextEncoding,
    utf8: Box<[u8]>,
    display: Box<str>,
}

impl Clone for SmallText {
    fn clone(&self) -> Self {
        Self {
            repr: self.repr.clone(),
        }
    }
}

impl Clone for SmallTextRepr {
    fn clone(&self) -> Self {
        match self {
            Self::Inline { len, buf } => Self::Inline {
                len: *len,
                buf: *buf,
            },
            Self::HeapOwned { text, shared } => {
                let shared = Arc::clone(shared.get_or_init(|| Arc::from(text.as_str())));
                Self::HeapShared(shared)
            }
            Self::HeapShared(text) => Self::HeapShared(Arc::clone(text)),
            Self::Raw { bytes, lossy } => Self::Raw {
                bytes: Arc::clone(bytes),
                lossy: Arc::clone(lossy),
            },
            Self::RawUtf16(raw) => Self::RawUtf16(Arc::clone(raw)),
        }
    }
}

impl SmallText {
    /// Longest text, in bytes, that is stored inline without a heap allocation.
    pub const INLINE_CAPACITY: usize = SMALL_TEXT_INLINE_CAP;

    /// Create a new SmallText from a string slice.
    #[inline]
    pub fn new(s: &str) -> Self {
        if s.len() <= SMALL_TEXT_INLINE_CAP {
            let mut buf = [0u8; SMALL_TEXT_INLINE_CAP];
            buf[..s.len()].copy_from_slice(s.as_bytes());
            Self {
                repr: SmallTextRepr::Inline {
                    len: s.len() as u8,
                    buf,
                },
            }
        } else {
            Self {
                repr: SmallTextRepr::HeapOwned {
                    text: s.to_owned(),
                    shared: OnceLock::new(),
                },
            }
        }
    }

    /// Create from an owned String, potentially reusing its allocation.
    #[inline]
    pub fn from_string<S>(s: S) -> Self
    where
        S: Into<String> + AsRef<str>,
    {
        if s.as_ref().len() <= SMALL_TEXT_INLINE_CAP {
            Self::new(s.as_ref())
        } else {
            Self {
                repr: SmallTextRepr::HeapOwned {
                    text: s.into(),
                    shared: OnceLock::new(),
                },
            }
        }
    }

    /// `left` followed by `right` in the inline representation, or `None` when
    /// the two do not fit in [`Self::INLINE_CAPACITY`] bytes.
    ///
    /// Each part must be valid UTF-8 on its own (whole code points), which
    /// makes the result valid UTF-8, the inline representation's invariant.
    fn inline_concat_utf8(left: &[u8], right: &[u8]) -> Option<Self> {
        let len = left.len() + right.len();
        if len > SMALL_TEXT_INLINE_CAP {
            return None;
        }
        let mut buf = [0u8; SMALL_TEXT_INLINE_CAP];
        buf[..left.len()].copy_from_slice(left);
        buf[left.len()..len].copy_from_slice(right);
        debug_assert!(simdutf8::basic::from_utf8(&buf[..len]).is_ok());
        Some(Self {
            repr: SmallTextRepr::Inline {
                len: u8::try_from(len).ok()?,
                buf,
            },
        })
    }

    /// Create from an `Arc<str>`, avoiding re-allocation if already heap.
    #[inline]
    pub fn from_arc(arc: Arc<str>) -> Self {
        if arc.len() <= SMALL_TEXT_INLINE_CAP {
            Self::new(&arc)
        } else {
            Self {
                repr: SmallTextRepr::HeapShared(arc),
            }
        }
    }

    /// Create SQLite TEXT from its exact byte payload.
    ///
    /// Valid UTF-8 retains the usual inline/owned fast paths. Invalid UTF-8 is
    /// kept byte-for-byte and exposed through [`Self::as_bytes_direct`].
    #[inline]
    pub fn from_bytes(bytes: &[u8]) -> Self {
        match simdutf8::basic::from_utf8(bytes) {
            Ok(text) => Self::new(text),
            Err(_) => Self::from_raw_bytes(Arc::from(bytes)),
        }
    }

    /// Create SQLite TEXT from shared exact bytes, retaining the allocation
    /// when the payload is not valid UTF-8.
    #[inline]
    pub fn from_arc_bytes(bytes: Arc<[u8]>) -> Self {
        match simdutf8::basic::from_utf8(&bytes) {
            Ok(text) => Self::new(text),
            Err(_) => Self::from_raw_bytes(bytes),
        }
    }

    /// Decode a SQLite TEXT record payload according to the database text
    /// encoding (bd-bld9w.1).
    ///
    /// UTF-8 payloads keep the byte-preserving fast path of [`Self::from_bytes`].
    /// UTF-16LE/BE payloads are decoded to canonical UTF-8: 16-bit code units are
    /// read in the declared byte order and converted through
    /// [`char::decode_utf16`], so a UTF-16 `sqlite_master` no longer decodes as
    /// `t\0a\0b\0l\0e\0`. A trailing odd byte is ignored. Malformed sequences
    /// retain their native code units for BINARY comparisons and record writes.
    #[must_use]
    pub fn from_record_text_bytes(bytes: &[u8], encoding: TextEncoding) -> Self {
        match encoding {
            TextEncoding::Utf8 => Self::from_bytes(bytes),
            TextEncoding::Utf16le | TextEncoding::Utf16be => {
                Self::from_utf16_record(bytes, encoding, false)
            }
        }
    }

    /// Like [`Self::from_record_text_bytes`] but materializes a wide, valid
    /// UTF-8 TEXT payload directly as a shared `Arc<str>` ([`SmallTextRepr::HeapShared`])
    /// instead of an owned `String` ([`SmallTextRepr::HeapOwned`]) (bd-rr46j).
    ///
    /// Short (inline) text and byte-preserving raw (non-UTF-8) text are
    /// unchanged. This lets a caller that must both cache and register a freshly
    /// decoded wide TEXT column pay a single `Arc<str>` allocation and share it
    /// via an O(1) refcount bump, instead of one owned `String` (for the
    /// register) plus a separate lazy `Arc::from` clone (for the decode cache).
    #[must_use]
    pub fn from_record_text_bytes_shared(bytes: &[u8], encoding: TextEncoding) -> Self {
        match encoding {
            TextEncoding::Utf8 => Self::from_bytes_shared(bytes),
            TextEncoding::Utf16le | TextEncoding::Utf16be => {
                Self::from_utf16_record(bytes, encoding, true)
            }
        }
    }

    fn from_utf16_record(bytes: &[u8], encoding: TextEncoding, shared: bool) -> Self {
        let (pairs, _) = bytes.as_chunks::<2>();
        let mut units = pairs.iter().map(|&pair| match encoding {
            TextEncoding::Utf16le => u16::from_le_bytes(pair),
            TextEncoding::Utf16be => u16::from_be_bytes(pair),
            TextEncoding::Utf8 => unreachable!("UTF-16 record decoder"),
        });
        if let Ok(text) = char::decode_utf16(units.clone()).collect::<Result<String, _>>() {
            return if shared {
                Self::from_str_shared(&text)
            } else {
                Self::from_string(text)
            };
        }

        // SQLite's UTF-8 projection consumes the next unit after any surrogate,
        // even a non-pair. A final solitary surrogate yields three non-UTF-8
        // bytes. Neither projection can reconstruct the original native record.
        let mut text = String::new();
        let mut trailing = None;
        while let Some(unit) = units.next() {
            let value = if (0xd800..=0xdfff).contains(&unit) {
                let Some(next) = units.next() else {
                    trailing = Some(unit);
                    break;
                };
                0x1_0000 + (u32::from(unit & 0x3ff) << 10) + u32::from(next & 0x3ff)
            } else {
                u32::from(unit)
            };
            text.push(char::from_u32(value).expect("decoded scalar is in the Unicode range"));
        }
        let mut utf8 = text.as_bytes().to_vec();
        if let Some(unit) = trailing {
            utf8.extend_from_slice(&[
                0xed,
                0x80 | u8::try_from((unit >> 6) & 0x3f).expect("six bits"),
                0x80 | u8::try_from(unit & 0x3f).expect("six bits"),
            ]);
            text.push(char::REPLACEMENT_CHARACTER);
        }
        Self {
            repr: SmallTextRepr::RawUtf16(Arc::new(RawUtf16 {
                bytes: pairs.as_flattened().into(),
                encoding,
                utf8: utf8.into_boxed_slice(),
                display: text.into_boxed_str(),
            })),
        }
    }

    /// UTF-8 byte payload variant of [`Self::from_record_text_bytes_shared`]:
    /// valid UTF-8 becomes inline (short) or `HeapShared` (wide); invalid UTF-8
    /// keeps the byte-preserving raw representation.
    ///
    /// ASCII is UTF-8, so a payload that fits inline and has no byte with its
    /// high bit set is copied in as [`Self::new`] would store it, without the
    /// general validation: one OR over the zero-padded buffer instead of ~100
    /// instructions for a ten-byte key (bd-w4pr1.13.28 follow-up, lever O1).
    #[inline]
    fn from_bytes_shared(bytes: &[u8]) -> Self {
        if bytes.len() <= SMALL_TEXT_INLINE_CAP {
            let mut buf = [0u8; SMALL_TEXT_INLINE_CAP];
            buf[..bytes.len()].copy_from_slice(bytes);
            if buf.iter().fold(0u8, |high, byte| high | byte) < 0x80 {
                return Self {
                    repr: SmallTextRepr::Inline {
                        len: bytes.len() as u8,
                        buf,
                    },
                };
            }
        }
        match simdutf8::basic::from_utf8(bytes) {
            Ok(text) => Self::from_str_shared(text),
            Err(_) => Self::from_raw_bytes(Arc::from(bytes)),
        }
    }

    /// Build directly into a shared `Arc<str>` for wide text; inline otherwise.
    #[inline]
    fn from_str_shared(s: &str) -> Self {
        if s.len() <= SMALL_TEXT_INLINE_CAP {
            Self::new(s)
        } else {
            Self {
                repr: SmallTextRepr::HeapShared(Arc::from(s)),
            }
        }
    }

    /// Encode this TEXT value as record-payload bytes for a database using the
    /// given text encoding (bd-bld9w.7) — the inverse of
    /// [`Self::from_record_text_bytes`].
    ///
    /// UTF-8 returns the value's exact bytes without copying (byte-preserving,
    /// including invalid UTF-8). UTF-16LE/BE encode the value's characters to
    /// 16-bit code units in the requested byte order. Invalid-UTF-8 raw TEXT is
    /// encoded from its lossy string form under UTF-16. Values read as UTF-16
    /// retain all complete code units, including unpaired surrogates.
    #[must_use]
    pub fn to_record_text_bytes(&self, encoding: TextEncoding) -> Cow<'_, [u8]> {
        match encoding {
            TextEncoding::Utf8 => Cow::Borrowed(self.as_bytes_direct()),
            TextEncoding::Utf16le | TextEncoding::Utf16be => {
                if let SmallTextRepr::RawUtf16(raw) = &self.repr {
                    return if encoding == raw.encoding {
                        Cow::Borrowed(&raw.bytes)
                    } else {
                        Cow::Owned(
                            raw.bytes
                                .as_chunks::<2>()
                                .0
                                .iter()
                                .flat_map(|&[a, b]| [b, a])
                                .collect(),
                        )
                    };
                }
                let little_endian = matches!(encoding, TextEncoding::Utf16le);
                let text = self.as_str();
                let mut bytes = Vec::with_capacity(text.len().saturating_mul(2));
                for unit in text.encode_utf16() {
                    let pair = if little_endian {
                        unit.to_le_bytes()
                    } else {
                        unit.to_be_bytes()
                    };
                    bytes.extend_from_slice(&pair);
                }
                Cow::Owned(bytes)
            }
        }
    }

    /// Byte length of this text value when serialized in `encoding`.
    ///
    /// Preserves raw byte counts for non-UTF-8 `Raw` values in UTF-8 mode and
    /// exact native UTF-16 byte lengths for `RawUtf16` values (including
    /// unpaired surrogates) without allocating.
    #[must_use]
    pub fn record_text_byte_len(&self, encoding: TextEncoding) -> usize {
        match encoding {
            TextEncoding::Utf8 => self.as_bytes_direct().len(),
            TextEncoding::Utf16le | TextEncoding::Utf16be => match &self.repr {
                SmallTextRepr::RawUtf16(raw) => raw.bytes.len(),
                _ => 2 * self.as_str().encode_utf16().count(),
            },
        }
    }

    /// Compare SQLite TEXT in the byte order of the BINARY collation.
    #[must_use]
    pub fn cmp_binary_in(&self, other: &Self, encoding: TextEncoding) -> Ordering {
        if encoding != TextEncoding::Utf8
            && (matches!(self.repr, SmallTextRepr::RawUtf16(_))
                || matches!(other.repr, SmallTextRepr::RawUtf16(_)))
        {
            return self
                .to_record_text_bytes(encoding)
                .cmp(&other.to_record_text_bytes(encoding));
        }
        binary_text_cmp(self.as_bytes_direct(), other.as_bytes_direct(), encoding)
    }

    // Different native UTF-16 sequences can project to the same UTF-8 bytes.
    // Keep them distinct when a sorter or a set compares canonical values.
    fn cmp_utf16_identity(&self, other: &Self) -> Ordering {
        match (&self.repr, &other.repr) {
            (SmallTextRepr::RawUtf16(_), SmallTextRepr::RawUtf16(_)) => {
                self.cmp_binary_in(other, TextEncoding::Utf16be)
            }
            (SmallTextRepr::RawUtf16(_), _) => Ordering::Greater,
            (_, SmallTextRepr::RawUtf16(_)) => Ordering::Less,
            _ => Ordering::Equal,
        }
    }

    /// Whether the BINARY collation finds the two texts equal.
    ///
    /// Texts that differ in an unpaired surrogate can share their UTF-8 form
    /// (`D800 0063` and `DC00 0063` both read as U+10063), so equal UTF-8 bytes
    /// alone do not decide it.
    #[inline]
    #[must_use]
    pub fn is_same_binary_text(&self, other: &Self) -> bool {
        self.as_bytes_direct() == other.as_bytes_direct() && self.cmp_utf16_identity(other).is_eq()
    }

    /// The UTF-16BE bytes of a text with an unpaired surrogate, which its
    /// UTF-8 form does not tell from every other text.
    #[inline]
    #[must_use]
    pub fn unpaired_utf16_bytes(&self) -> Option<Cow<'_, [u8]>> {
        matches!(self.repr, SmallTextRepr::RawUtf16(_))
            .then(|| self.to_record_text_bytes(TextEncoding::Utf16be))
    }

    #[inline]
    fn from_raw_bytes(bytes: Arc<[u8]>) -> Self {
        debug_assert!(simdutf8::basic::from_utf8(&bytes).is_err());
        let lossy: Arc<str> = Arc::from(String::from_utf8_lossy(&bytes).into_owned());
        Self {
            repr: SmallTextRepr::Raw { bytes, lossy },
        }
    }

    /// Overwrite this string, reusing the existing heap allocation when the
    /// value is still single-owner.
    #[inline]
    pub fn overwrite(&mut self, s: &str) {
        if s.len() <= SMALL_TEXT_INLINE_CAP {
            let mut buf = [0u8; SMALL_TEXT_INLINE_CAP];
            buf[..s.len()].copy_from_slice(s.as_bytes());
            self.repr = SmallTextRepr::Inline {
                len: s.len() as u8,
                buf,
            };
            return;
        }

        match &mut self.repr {
            SmallTextRepr::HeapOwned { text, shared } => {
                text.clear();
                text.push_str(s);
                if shared.get().is_some() {
                    *shared = OnceLock::new();
                }
            }
            _ => {
                self.repr = SmallTextRepr::HeapOwned {
                    text: s.to_owned(),
                    shared: OnceLock::new(),
                };
            }
        }
    }

    /// Overwrite this value from an exact SQLite TEXT byte payload.
    #[inline]
    pub fn overwrite_bytes(&mut self, bytes: &[u8]) {
        match simdutf8::basic::from_utf8(bytes) {
            Ok(text) => self.overwrite(text),
            Err(_) => *self = Self::from_raw_bytes(Arc::from(bytes)),
        }
    }

    /// Get the string as a slice.
    ///
    /// OPT-UTF8: the inline buffer is always valid UTF-8 by construction (see
    /// the constructors and [`Self::overwrite`]), but because
    /// `forbid(unsafe_code)` prevents `from_utf8_unchecked` we must run a
    /// validator. `simdutf8::basic::from_utf8` is a drop-in for
    /// `std::str::from_utf8` that uses runtime-dispatched SIMD and is
    /// ~3-10x faster on the ASCII-dominant TEXT payloads that make up the
    /// majority of real SQL workloads.
    #[inline]
    pub fn as_str(&self) -> &str {
        match &self.repr {
            SmallTextRepr::Inline { len, buf } => simdutf8::basic::from_utf8(&buf[..*len as usize])
                .expect("SmallText inline representation must always contain valid UTF-8"),
            SmallTextRepr::HeapOwned { text, .. } => text.as_str(),
            SmallTextRepr::HeapShared(text) => text,
            SmallTextRepr::Raw { lossy, .. } => lossy,
            SmallTextRepr::RawUtf16(raw) => &raw.display,
        }
    }

    /// Return a borrowed string only when the exact TEXT payload is UTF-8.
    #[inline]
    #[must_use]
    pub fn as_str_checked(&self) -> Option<&str> {
        match &self.repr {
            SmallTextRepr::Raw { .. } => None,
            SmallTextRepr::RawUtf16(raw) => std::str::from_utf8(&raw.utf8).ok(),
            _ => Some(self.as_str()),
        }
    }

    /// Whether the exact TEXT payload is valid UTF-8.
    #[inline]
    #[must_use]
    pub fn is_valid_utf8(&self) -> bool {
        match &self.repr {
            SmallTextRepr::Raw { .. } => false,
            SmallTextRepr::RawUtf16(raw) => std::str::from_utf8(&raw.utf8).is_ok(),
            _ => true,
        }
    }

    /// The bytes of a text that [`Self::as_str`] only approximates: invalid
    /// UTF-8, or UTF-16 with an unpaired surrogate.
    ///
    /// No string literal holds such a text. `CAST(x'…' AS TEXT)` of these
    /// bytes does (bd-rawtx).
    #[inline]
    #[must_use]
    pub fn bytes_beyond_str(&self) -> Option<&[u8]> {
        match &self.repr {
            SmallTextRepr::Raw { bytes, .. } => Some(bytes),
            SmallTextRepr::RawUtf16(raw) => Some(&raw.bytes),
            _ => None,
        }
    }

    /// Get the raw bytes of this text value without going through `&str`.
    ///
    /// Unlike [`Self::as_str`] (which returns a cached lossy view for a raw
    /// payload), this directly returns the exact stored bytes. The slice can
    /// therefore be invalid UTF-8 when the value came from SQLite record bytes
    /// or a BLOB-to-TEXT cast.
    ///
    /// This is useful on hot paths where a byte-wise equality check is the
    /// only operation performed — for example, the record-decode fast path
    /// that reuses an existing slot when incoming bytes match what is already
    /// there. Skipping the internal `from_utf8` of `as_str` measurably
    /// reduces per-column decode cost on INSERT/SELECT workloads.
    #[inline]
    #[must_use]
    pub fn as_bytes_direct(&self) -> &[u8] {
        match &self.repr {
            SmallTextRepr::Inline { len, buf } => &buf[..*len as usize],
            SmallTextRepr::HeapOwned { text, .. } => text.as_bytes(),
            SmallTextRepr::HeapShared(text) => text.as_bytes(),
            SmallTextRepr::Raw { bytes, .. } => bytes,
            SmallTextRepr::RawUtf16(raw) => &raw.utf8,
        }
    }

    /// Get the length in bytes.
    #[inline]
    pub fn len(&self) -> usize {
        match &self.repr {
            SmallTextRepr::Inline { len, .. } => *len as usize,
            SmallTextRepr::HeapOwned { text, .. } => text.len(),
            SmallTextRepr::HeapShared(text) => text.len(),
            SmallTextRepr::Raw { bytes, .. } => bytes.len(),
            SmallTextRepr::RawUtf16(raw) => raw.utf8.len(),
        }
    }

    /// Check if empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Check if stored inline (no heap allocation).
    #[inline]
    pub fn is_inline(&self) -> bool {
        matches!(&self.repr, SmallTextRepr::Inline { .. })
    }

    /// Convert to `Arc<str>`, potentially allocating if currently inline.
    #[inline]
    pub fn into_arc(self) -> Arc<str> {
        match self.repr {
            SmallTextRepr::Inline { len, buf } => {
                // See `as_str` for the simdutf8 rationale.
                let s = simdutf8::basic::from_utf8(&buf[..len as usize])
                    .expect("SmallText inline representation must always contain valid UTF-8");
                Arc::from(s)
            }
            SmallTextRepr::HeapOwned { text, shared } => shared
                .into_inner()
                .unwrap_or_else(|| Arc::<str>::from(text)),
            SmallTextRepr::HeapShared(text) => text,
            SmallTextRepr::Raw { lossy, .. } => lossy,
            SmallTextRepr::RawUtf16(raw) => Arc::from(&*raw.display),
        }
    }
}

impl Default for SmallText {
    #[inline]
    fn default() -> Self {
        Self::new("")
    }
}

impl fmt::Debug for SmallText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), f)
    }
}

impl fmt::Display for SmallText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self.as_str(), f)
    }
}

impl PartialEq for SmallText {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        if matches!(self.repr, SmallTextRepr::RawUtf16(_))
            || matches!(other.repr, SmallTextRepr::RawUtf16(_))
        {
            return self.cmp_utf16_identity(other).is_eq();
        }
        #[cfg(feature = "bench-internals")]
        if SMALL_TEXT_DIRECT_TRAITS_FOR_BENCH.load(std::sync::atomic::Ordering::Relaxed) {
            SMALL_TEXT_DIRECT_TRAIT_HITS_FOR_BENCH
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return self.as_bytes_direct() == other.as_bytes_direct();
        }
        match (self.as_str_checked(), other.as_str_checked()) {
            (Some(left), Some(right)) => left == right,
            _ => self.as_bytes_direct() == other.as_bytes_direct(),
        }
    }
}

impl Eq for SmallText {}

impl PartialOrd for SmallText {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SmallText {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        if matches!(self.repr, SmallTextRepr::RawUtf16(_))
            || matches!(other.repr, SmallTextRepr::RawUtf16(_))
        {
            return self
                .as_bytes_direct()
                .cmp(other.as_bytes_direct())
                .then_with(|| self.cmp_utf16_identity(other));
        }
        #[cfg(feature = "bench-internals")]
        if SMALL_TEXT_DIRECT_TRAITS_FOR_BENCH.load(std::sync::atomic::Ordering::Relaxed) {
            SMALL_TEXT_DIRECT_TRAIT_HITS_FOR_BENCH
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return self.as_bytes_direct().cmp(other.as_bytes_direct());
        }
        match (self.as_str_checked(), other.as_str_checked()) {
            (Some(left), Some(right)) => left.cmp(right),
            _ => self.as_bytes_direct().cmp(other.as_bytes_direct()),
        }
    }
}

impl Hash for SmallText {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        #[cfg(feature = "bench-internals")]
        if SMALL_TEXT_DIRECT_TRAITS_FOR_BENCH.load(std::sync::atomic::Ordering::Relaxed) {
            SMALL_TEXT_DIRECT_TRAIT_HITS_FOR_BENCH
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            state.write(self.as_bytes_direct());
            state.write_u8(0xff);
            return;
        }
        if let Some(text) = self.as_str_checked() {
            text.hash(state);
        } else {
            state.write(self.as_bytes_direct());
            state.write_u8(0xff);
        }
    }
}

impl From<&str> for SmallText {
    #[inline]
    fn from(s: &str) -> Self {
        Self::new(s)
    }
}

impl From<String> for SmallText {
    #[inline]
    fn from(s: String) -> Self {
        Self::from_string(s)
    }
}

impl From<Arc<str>> for SmallText {
    #[inline]
    fn from(arc: Arc<str>) -> Self {
        Self::from_arc(arc)
    }
}

impl AsRef<str> for SmallText {
    #[inline]
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl std::ops::Deref for SmallText {
    type Target = str;

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.as_str()
    }
}

impl std::borrow::Borrow<str> for SmallText {
    #[inline]
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

// Serde implementations for SmallText
impl serde::Serialize for SmallText {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let Some(text) = self.as_str_checked() else {
            return Err(serde::ser::Error::custom(
                "SQLite TEXT containing invalid UTF-8 cannot be serialized as a Rust string",
            ));
        };
        serializer.serialize_str(text)
    }
}

impl<'de> serde::Deserialize<'de> for SmallText {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        Ok(Self::from_string(s))
    }
}

/// Scan the longest SQLite numeric prefix from a byte slice.
///
/// Recognises `[+-]? [0-9]* ('.' [0-9]*)? ([eE] [+-]? [0-9]+)?`.
/// Returns the byte offset where the prefix ends, or 0 if no numeric prefix
/// is present.
fn scan_numeric_prefix(bytes: &[u8]) -> usize {
    if bytes.is_empty() {
        return 0;
    }

    let mut i = 0usize;
    if bytes[i] == b'+' || bytes[i] == b'-' {
        i += 1;
    }

    let mut has_digit = false;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        has_digit = true;
        i += 1;
    }

    if i < bytes.len() && bytes[i] == b'.' {
        i += 1;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            has_digit = true;
            i += 1;
        }
    }

    if !has_digit {
        return 0;
    }

    if i < bytes.len() && (bytes[i] == b'e' || bytes[i] == b'E') {
        let exp_start = i;
        i += 1;
        if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
            i += 1;
        }
        if i < bytes.len() && bytes[i].is_ascii_digit() {
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
        } else {
            i = exp_start;
        }
    }

    i
}

/// Parse the longest signed decimal integer prefix, saturating at `i64` bounds.
///
/// INTEGER conversion stops before a decimal point or exponent. Accumulating
/// directly in integers also preserves digits beyond `f64`'s exact range.
fn parse_integer_prefix_bytes(b: &[u8]) -> i64 {
    let mut start = 0;
    while start < b.len() && matches!(b[start], b' ' | b'\t'..=b'\r') {
        start += 1;
    }
    let negative = b.get(start) == Some(&b'-');
    if matches!(b.get(start), Some(b'+' | b'-')) {
        start += 1;
    }

    // Accumulate negatively so i64::MIN is representable without an unsigned
    // cast or a special-case final digit. Overflow remains saturated.
    let mut value = 0_i64;
    for &byte in &b[start..] {
        if !byte.is_ascii_digit() {
            break;
        }
        value = value
            .saturating_mul(10)
            .saturating_sub(i64::from(byte - b'0'));
    }
    if negative {
        value
    } else {
        value.saturating_neg()
    }
}

/// Parse the longest signed decimal integer prefix of `s`.
fn parse_integer_prefix(s: &str) -> i64 {
    parse_integer_prefix_bytes(s.as_bytes())
}

/// Parse the longest numeric prefix of `b` as a float.
fn parse_float_prefix_bytes(b: &[u8]) -> f64 {
    let mut start = 0;
    while start < b.len() && matches!(b[start], b' ' | b'\t'..=b'\r') {
        start += 1;
    }
    let trimmed = &b[start..];
    let end = scan_numeric_prefix(trimmed);
    if end == 0 {
        return 0.0;
    }
    // SAFETY: scan_numeric_prefix only advances over ASCII bytes (digits, +, -, ., e, E),
    // so the slice is always valid UTF-8.
    let s = std::str::from_utf8(&trimmed[..end]).unwrap_or("");
    s.parse::<f64>().unwrap_or(0.0)
}

/// Parse the longest numeric prefix of `s` as a float.
fn parse_float_prefix(s: &str) -> f64 {
    parse_float_prefix_bytes(s.as_bytes())
}

fn trim_sqlite_ascii_whitespace(s: &str) -> &str {
    // SQLite accepts vertical tab too; Rust's ASCII whitespace predicate does not.
    s.trim_matches(|ch: char| matches!(ch, ' ' | '\t'..='\r'))
}

/// bd-x7ysp: the part of `s` SQLite reads a number from, and whether bytes
/// follow it. `sqlite3AtoF` reads a value as a C string, so its number ends at
/// the first NUL; `sqlite3Atoi64` reads every byte and counts that NUL as text
/// after the number, so such a value is never an exact integer.
fn split_at_first_nul(s: &str) -> (&str, bool) {
    s.split_once('\0')
        .map_or((s, false), |(head, _)| (head, true))
}

/// The integers `sqlite3RealSameAsInt` accepts back from their double:
/// [-2^51, 2^51).
const REAL_SAME_AS_INT: std::ops::Range<i64> = -(1 << 51)..1 << 51;

/// SQLite integer affinity excludes both endpoint integers when starting
/// from REAL (`sqlite3VdbeIntegerAffinity`, ticket #3922). In particular, casting
/// `i64::MAX` to `f64` rounds up, so a round-trip check alone is insufficient.
#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::float_cmp
)]
fn float_to_affinity_integer(value: f64) -> Option<i64> {
    if value <= -9_223_372_036_854_775_808.0 || value >= 9_223_372_036_854_775_808.0 {
        return None;
    }
    let integer = value as i64;
    (integer as f64 == value).then_some(integer)
}

fn cast_text_prefix_to_numeric(s: &str) -> SqliteValue {
    let trimmed = trim_sqlite_ascii_whitespace(s);
    let end = scan_numeric_prefix(trimmed.as_bytes());
    if end == 0 {
        return SqliteValue::Integer(0);
    }

    let prefix = &trimmed[..end];
    let is_integer_syntax = !prefix
        .as_bytes()
        .iter()
        .any(|byte| matches!(*byte, b'.' | b'e' | b'E'));

    if is_integer_syntax && let Ok(value) = prefix.parse::<i64>() {
        return SqliteValue::Integer(value);
    }

    if let Ok(value) = prefix.parse::<f64>() {
        // CAST AS NUMERIC uses SQLite's conservative signed 51-bit
        // round-trip range for REAL syntax, not the wider affinity range.
        // Integer syntax above still retains the complete signed i64 range.
        if value.is_finite() && (-2_251_799_813_685_248.0..2_251_799_813_685_248.0).contains(&value)
        {
            #[allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
            let truncated = value as i64;
            #[allow(clippy::float_cmp, clippy::cast_precision_loss)]
            if truncated as f64 == value {
                return SqliteValue::Integer(truncated);
            }
        }
        return SqliteValue::Float(value);
    }

    SqliteValue::Integer(0)
}

/// A dynamically-typed SQLite value.
///
/// Corresponds to C SQLite's `sqlite3_value` / `Mem` type. SQLite has five
/// fundamental storage classes: NULL, INTEGER, REAL, TEXT, and BLOB.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum SqliteValue {
    /// A NULL value.
    Null,
    /// A signed 64-bit integer.
    Integer(i64),
    /// A 64-bit IEEE floating point number.
    Float(f64),
    /// A SQLite TEXT value.
    ///
    /// Uses `SmallText` for small-string optimization: strings ≤ 23 bytes
    /// are stored inline without heap allocation. Longer valid UTF-8 strings
    /// use shared string storage; invalid UTF-8 remains exact raw bytes.
    Text(SmallText),
    /// A binary large object.
    ///
    /// Uses `Arc<[u8]>` for the same O(1)-clone benefit as `Text`.
    Blob(Arc<[u8]>),
}

impl SqliteValue {
    /// Returns the type affinity that best describes this value.
    pub const fn affinity(&self) -> TypeAffinity {
        match self {
            Self::Null | Self::Blob(_) => TypeAffinity::Blob,
            Self::Integer(_) => TypeAffinity::Integer,
            Self::Float(_) => TypeAffinity::Real,
            Self::Text(_) => TypeAffinity::Text,
        }
    }

    /// Returns the storage class of this value.
    pub const fn storage_class(&self) -> StorageClass {
        match self {
            Self::Null => StorageClass::Null,
            Self::Integer(_) => StorageClass::Integer,
            Self::Float(_) => StorageClass::Real,
            Self::Text(_) => StorageClass::Text,
            Self::Blob(_) => StorageClass::Blob,
        }
    }

    /// Whether [`Self::apply_affinity`] with `affinity` returns this value
    /// unchanged because its storage class already has that affinity: any
    /// value under BLOB affinity; NULL, TEXT and BLOB under TEXT; NULL,
    /// INTEGER and BLOB under NUMERIC and INTEGER; NULL, REAL and BLOB under
    /// REAL.
    ///
    /// `false` does not mean the value would change (TEXT `'abc'` under
    /// INTEGER stays TEXT); it means only `apply_affinity` can tell. A caller
    /// may skip the coercion of a value for which this is `true`.
    #[must_use]
    pub const fn affinity_is_noop(&self, affinity: TypeAffinity) -> bool {
        match affinity {
            TypeAffinity::Blob => true,
            TypeAffinity::Text => matches!(self, Self::Null | Self::Text(_) | Self::Blob(_)),
            TypeAffinity::Numeric | TypeAffinity::Integer => {
                matches!(self, Self::Null | Self::Integer(_) | Self::Blob(_))
            }
            // bd-kqb76: REAL affinity normalizes -0.0 to +0.0 (matching stock's
            // sqlite3VdbeIntegerAffinity / MEM_IntReal storage rule), so -0.0 is
            // NOT a no-op under REAL affinity.
            TypeAffinity::Real => match self {
                Self::Null | Self::Blob(_) => true,
                Self::Float(f) => f.to_bits() != (-0.0_f64).to_bits(),
                Self::Integer(_) | Self::Text(_) => false,
            },
        }
    }

    /// Apply column type affinity coercion (advisory mode).
    ///
    /// In non-STRICT tables, affinity is advisory: values are coerced when
    /// possible but never rejected. Follows SQLite §3.4 rules from
    /// <https://www.sqlite.org/datatype3.html#type_affinity_of_a_column>.
    ///
    /// - TEXT affinity: numeric values converted to text before storing.
    /// - NUMERIC affinity: text parsed as integer/real if well-formed; exact-integer reals become integer.
    /// - INTEGER affinity: identical to NUMERIC for storage/comparison coercion (differ only in CAST).
    /// - REAL affinity: like NUMERIC, plus integers forced to float.
    /// - BLOB affinity: no conversion.
    #[must_use]
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_precision_loss,
        clippy::float_cmp
    )]
    pub fn apply_affinity(self, affinity: TypeAffinity) -> Self {
        match affinity {
            TypeAffinity::Blob => self,
            TypeAffinity::Text => match self {
                Self::Null | Self::Text(_) | Self::Blob(_) => self,
                Self::Integer(_) | Self::Float(_) => {
                    let t = self.to_text();
                    Self::Text(SmallText::from_string(t))
                }
            },
            TypeAffinity::Numeric | TypeAffinity::Integer => match &self {
                Self::Text(s) => try_coerce_text_to_numeric(s.as_str()).unwrap_or(self),
                Self::Float(f) => float_to_affinity_integer(*f).map_or(self, Self::Integer),
                _ => self,
            },
            TypeAffinity::Real => match &self {
                Self::Text(s) => try_coerce_text_to_numeric(s.as_str())
                    .map(|v| match v {
                        Self::Integer(i) => Self::Float(i as f64),
                        Self::Float(f) if f.to_bits() == (-0.0_f64).to_bits() => Self::Float(0.0),
                        other => other,
                    })
                    .unwrap_or(self),
                Self::Integer(i) => Self::Float(*i as f64),
                // bd-kqb76: stock applies REAL storage affinity through
                // sqlite3VdbeIntegerAffinity so -0.0 never retains its sign
                // bit in a REAL column (reads back as +0.0). CAST AS REAL uses
                // its own path and keeps -0.0.
                Self::Float(f) if f.to_bits() == (-0.0_f64).to_bits() => Self::Float(0.0),
                _ => self,
            },
        }
    }

    /// Validate a value against a STRICT table column type.
    ///
    /// NULL is always accepted (nullability is enforced separately via NOT NULL).
    /// Returns `Ok(value)` with possible implicit coercion (REAL columns accept
    /// integers, converting them to float), or `Err` if the storage class is
    /// incompatible.
    #[allow(clippy::cast_precision_loss)]
    pub fn validate_strict(self, col_type: StrictColumnType) -> Result<Self, StrictTypeError> {
        if matches!(self, Self::Null) {
            return Ok(self);
        }
        match col_type {
            StrictColumnType::Any => Ok(self),
            StrictColumnType::Integer => match self {
                Self::Integer(_) => Ok(self),
                // GH #272: a REAL whose value is exactly an integer stores as
                // INTEGER in a STRICT INTEGER column (3.0 -> 3); a fractional or
                // out-of-range REAL stays a type error. The round-trip through
                // i64 is the lossless test SQLite applies.
                Self::Float(fl) => {
                    float_to_affinity_integer(fl)
                        .map(Self::Integer)
                        .ok_or(StrictTypeError {
                            expected: col_type,
                            actual: StorageClass::Real,
                        })
                }
                // GH #163: STRICT accepts a TEXT value that losslessly converts
                // to the column's declared type (stock sqlite3 STRICT). For an
                // INTEGER column only text parsing to an integer qualifies —
                // '1.5' or 'abc' stay a type error.
                Self::Text(s) => match try_coerce_text_to_numeric(s.as_str()) {
                    Some(v @ Self::Integer(_)) => Ok(v),
                    _ => Err(StrictTypeError {
                        expected: col_type,
                        actual: StorageClass::Text,
                    }),
                },
                other => Err(StrictTypeError {
                    expected: col_type,
                    actual: other.storage_class(),
                }),
            },
            StrictColumnType::Real => match self {
                Self::Float(f) if f.to_bits() == (-0.0_f64).to_bits() => Ok(Self::Float(0.0)),
                Self::Float(_) => Ok(self),
                Self::Integer(i) => Ok(Self::Float(i as f64)),
                // GH #163: numeric-looking TEXT losslessly converts into a REAL
                // column (integer text promotes to float).
                Self::Text(s) => match try_coerce_text_to_numeric(s.as_str()) {
                    Some(Self::Integer(i)) => Ok(Self::Float(i as f64)),
                    Some(Self::Float(f)) if f.to_bits() == (-0.0_f64).to_bits() => {
                        Ok(Self::Float(0.0))
                    }
                    Some(v @ Self::Float(_)) => Ok(v),
                    _ => Err(StrictTypeError {
                        expected: col_type,
                        actual: StorageClass::Text,
                    }),
                },
                other => Err(StrictTypeError {
                    expected: col_type,
                    actual: other.storage_class(),
                }),
            },
            StrictColumnType::Text => match self {
                Self::Text(_) => Ok(self),
                // GH #272: TEXT affinity converts INTEGER/REAL to their text form
                // in a STRICT TEXT column (stock sqlite3): 1 -> '1', 1.5 -> '1.5'.
                // BLOB is not convertible under TEXT affinity and stays a type
                // error.
                Self::Integer(i) => Ok(Self::Text(SmallText::from_string(i.to_string()))),
                Self::Float(fl) => Ok(Self::Text(SmallText::from_string(format_sqlite_float(fl)))),
                other => Err(StrictTypeError {
                    expected: col_type,
                    actual: other.storage_class(),
                }),
            },
            StrictColumnType::Blob => match self {
                Self::Blob(_) => Ok(self),
                other => Err(StrictTypeError {
                    expected: col_type,
                    actual: other.storage_class(),
                }),
            },
        }
    }

    /// Returns true if this is a NULL value.
    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub const fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// Try to extract an integer value.
    #[inline]
    pub const fn as_integer(&self) -> Option<i64> {
        match self {
            Self::Integer(i) => Some(*i),
            _ => None,
        }
    }

    /// Match an integer key without truncating the comparison operand.
    ///
    /// Unlike column affinity, an exactly integral REAL at the lower
    /// endpoint is a valid key. The upper endpoint +2^63 is out of range.
    /// Unlike CAST, require a complete numeric string and reject blobs.
    #[inline]
    pub fn to_exact_integer(&self) -> Option<i64> {
        let real = match self {
            Self::Integer(i) => return Some(*i),
            Self::Float(f) => *f,
            Self::Text(s) => match try_coerce_text_to_numeric(s.as_str())? {
                Self::Integer(i) => return Some(i),
                Self::Float(f) => f,
                _ => return None,
            },
            Self::Blob(_) | Self::Null => return None,
        };
        if real.to_bits() == (-9_223_372_036_854_775_808.0_f64).to_bits() {
            Some(i64::MIN)
        } else {
            float_to_affinity_integer(real)
        }
    }

    /// Apply the integer requirement for rowid assignment, LIMIT and OFFSET.
    ///
    /// An incoming REAL can be an exact integer at the lower endpoint. A
    /// string has to become INTEGER through numeric affinity itself. In
    /// particular, the decimal spelling of -2^63 stays REAL and fails here
    /// even though it compares equal to the minimum rowid in a predicate.
    #[inline]
    pub fn to_required_integer(&self) -> Option<i64> {
        match self {
            Self::Text(s) => try_coerce_text_to_numeric(s.as_str())?.as_integer(),
            _ => self.to_exact_integer(),
        }
    }

    /// Try to extract a float value.
    #[inline]
    pub fn as_float(&self) -> Option<f64> {
        match self {
            Self::Float(f) => Some(*f),
            _ => None,
        }
    }

    /// Try to extract a text reference.
    #[inline]
    pub fn as_text(&self) -> Option<&str> {
        match self {
            Self::Text(s) => Some(s),
            _ => None,
        }
    }

    /// Try to extract a blob reference.
    #[inline]
    pub fn as_blob(&self) -> Option<&[u8]> {
        match self {
            Self::Blob(b) => Some(b),
            _ => None,
        }
    }

    /// Convert to an integer following SQLite's type coercion rules.
    ///
    /// - NULL -> 0
    /// - Integer -> itself
    /// - Float -> truncated to i64
    /// - Text -> attempt to parse, 0 on failure
    /// - Blob -> parse bytes as numeric string, 0 on failure
    #[inline(always)]
    #[allow(clippy::inline_always)]
    #[allow(clippy::cast_possible_truncation)]
    pub fn to_integer(&self) -> i64 {
        match self {
            Self::Null => 0,
            Self::Integer(i) => *i,
            Self::Float(f) => *f as i64,
            Self::Text(s) => parse_integer_prefix(s),
            Self::Blob(b) => parse_integer_prefix_bytes(b),
        }
    }

    /// Convert to a float following SQLite's type coercion rules.
    ///
    /// - NULL -> 0.0
    /// - Integer -> as f64
    /// - Float -> itself
    /// - Text -> attempt to parse, 0.0 on failure
    /// - Blob -> parse bytes as numeric string, 0.0 on failure
    #[inline(always)]
    #[allow(clippy::inline_always)]
    #[allow(clippy::cast_precision_loss)]
    pub fn to_float(&self) -> f64 {
        match self {
            Self::Null => 0.0,
            Self::Integer(i) => *i as f64,
            Self::Float(f) => *f,
            Self::Text(s) => parse_float_prefix(s),
            Self::Blob(b) => parse_float_prefix_bytes(b),
        }
    }

    /// Whether this value satisfies a SQL boolean predicate. NULL is false here.
    /// TEXT and BLOB use the real numeric prefix, including its exponent.
    #[must_use]
    pub fn is_sql_truthy(&self) -> bool {
        match self {
            Self::Integer(n) => *n != 0,
            value => value.to_float() != 0.0,
        }
    }

    /// Evaluate a SQL predicate in the database's text encoding. SQLite
    /// interprets BLOB bytes as text in that encoding for numeric conversion.
    #[must_use]
    pub fn is_sql_truthy_in(&self, encoding: TextEncoding) -> bool {
        let Self::Blob(bytes) = self else {
            return self.is_sql_truthy();
        };
        let (low, high) = match encoding {
            TextEncoding::Utf8 => return self.is_sql_truthy(),
            TextEncoding::Utf16le => (0, 1),
            TextEncoding::Utf16be => (1, 0),
        };
        // A numeric prefix contains only ASCII code units. Stop before binary
        // payload following the number and ignore an incomplete final unit.
        let mut prefix = smallvec::SmallVec::<[u8; 32]>::new();
        for pair in bytes.as_chunks::<2>().0 {
            let ch = pair[low];
            if pair[high] != 0 {
                break;
            }
            if prefix.is_empty() && matches!(ch, b' ' | b'\t'..=b'\r') {
                continue;
            }
            if !matches!(ch, b'0'..=b'9' | b'.' | b'+' | b'-' | b'e' | b'E') {
                break;
            }
            prefix.push(ch);
        }
        parse_float_prefix_bytes(&prefix) != 0.0
    }

    /// Coerce a value for SQLite `sum()` accumulation.
    ///
    /// `sum()` keeps integer accumulation only for INTEGER values and text that
    /// is entirely a signed 64-bit integer literal after trimming SQLite ASCII
    /// whitespace. Other text and all blobs participate through the REAL
    /// accumulator, even when their numeric prefix is integer-looking.
    #[must_use]
    pub fn to_sum_numeric_value(&self) -> Self {
        match self {
            Self::Null => Self::Null,
            Self::Integer(i) => Self::Integer(*i),
            Self::Float(f) => Self::Float(*f),
            Self::Text(s) => {
                // bd-x7ysp: `sqlite3_value_numeric_type` runs
                // `applyNumericAffinity(pMem, 0)`. An integer before a NUL
                // fails the exact `sqlite3Atoi64` test, so it stays INTEGER
                // only where `sqlite3RealSameAsInt` holds.
                let (head, nul_tail) = split_at_first_nul(s.as_str());
                match trim_sqlite_ascii_whitespace(head).parse::<i64>() {
                    Ok(integer) if !nul_tail || REAL_SAME_AS_INT.contains(&integer) => {
                        Self::Integer(integer)
                    }
                    _ => Self::Float(parse_float_prefix(s)),
                }
            }
            Self::Blob(b) => Self::Float(parse_float_prefix_bytes(b)),
        }
    }

    /// Borrow the inner text string without allocating.
    ///
    /// Returns `Some(&str)` for `Text` values, `None` otherwise.
    /// Use this in comparisons, LIKE patterns, and WHERE clause
    /// evaluation to avoid the clone that `to_text()` incurs.
    #[inline]
    #[must_use]
    pub fn as_text_str(&self) -> Option<&str> {
        match self {
            Self::Text(s) => Some(s),
            _ => None,
        }
    }

    /// Borrow the inner blob bytes without allocating.
    #[inline]
    #[must_use]
    pub fn as_blob_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Blob(b) => Some(b),
            _ => None,
        }
    }

    /// Convert to a Rust `String` representation of this value.
    ///
    /// This boundary is necessarily lossy for invalid UTF-8 BLOB/TEXT bytes.
    /// SQL CAST paths use `SmallText::from_arc_bytes` instead so SQLite TEXT
    /// remains byte-preserving. For a SQL-literal hex format (`X'...'`), use
    /// the `Display` impl.
    pub fn to_text(&self) -> String {
        match self {
            Self::Null => String::new(),
            Self::Integer(i) => i.to_string(),
            Self::Float(f) => format_sqlite_float(*f),
            Self::Text(s) => s.to_string(),
            Self::Blob(b) => String::from_utf8_lossy(b).into_owned(),
        }
    }

    /// The exact bytes SQLite uses when it treats this value as TEXT.
    ///
    /// SQLite reinterprets a BLOB as TEXT without validating or rewriting its
    /// bytes, and a TEXT value may already hold invalid UTF-8. Unlike
    /// [`Self::to_text`], this never substitutes U+FFFD. NULL yields no bytes.
    #[must_use]
    pub fn text_bytes(&self) -> Cow<'_, [u8]> {
        match self {
            Self::Null => Cow::Borrowed(&[]),
            Self::Integer(i) => Cow::Owned(i.to_string().into_bytes()),
            Self::Float(f) => Cow::Owned(format_sqlite_float(*f).into_bytes()),
            Self::Text(s) => Cow::Borrowed(s.as_bytes_direct()),
            Self::Blob(b) => Cow::Borrowed(b),
        }
    }

    /// `CAST(self AS …)` to a type of `affinity`, in a database that stores
    /// TEXT in `encoding` (SQLite's `sqlite3VdbeMemCast`).
    ///
    /// Unlike a column of that affinity, a CAST always converts. A BLOB cast to
    /// anything else is its bytes taken as TEXT in `encoding` (bd-f3s2l): a
    /// UTF-16 database drops an odd last byte. INTEGER, REAL and NUMERIC read
    /// the number the text begins with, 0 if there is none; an INTEGER ends
    /// before a decimal point or an exponent, so `'1e3'` is 1. TEXT cast to
    /// TEXT keeps its bytes, whether or not they are valid.
    #[must_use]
    pub fn cast_to(self, affinity: TypeAffinity, encoding: TextEncoding) -> Self {
        let value = match self {
            Self::Blob(bytes) if affinity != TypeAffinity::Blob => Self::Text(match encoding {
                TextEncoding::Utf8 => SmallText::from_arc_bytes(bytes),
                TextEncoding::Utf16le | TextEncoding::Utf16be => {
                    SmallText::from_record_text_bytes(&bytes, encoding)
                }
            }),
            value => value,
        };
        match (affinity, value) {
            (_, Self::Null) => Self::Null,
            (TypeAffinity::Integer, value) => Self::Integer(value.to_integer()),
            (TypeAffinity::Real, value) => Self::Float(value.to_float()),
            (TypeAffinity::Numeric, value) => value.cast_to_numeric(),
            (TypeAffinity::Text, text @ Self::Text(_))
            | (TypeAffinity::Blob, text @ Self::Blob(_)) => text,
            (TypeAffinity::Text, number) => Self::Text(number.to_text().into()),
            (TypeAffinity::Blob, Self::Text(text)) => {
                Self::Blob(Arc::from(text.to_record_text_bytes(encoding)))
            }
            (TypeAffinity::Blob, number) => {
                let text = SmallText::from(number.to_text());
                Self::Blob(Arc::from(text.to_record_text_bytes(encoding)))
            }
        }
    }

    /// SQL `self || rhs` in a database whose text is stored in `encoding`.
    ///
    /// NULL if either operand is NULL; otherwise TEXT holding the text bytes of
    /// `self` followed by those of `rhs`. A BLOB operand contributes its raw
    /// bytes, so `x'00ff' || x'aa'` is the three bytes `00 FF AA`, as in SQLite.
    /// In UTF-16 all bytes are that encoding's: `x'6100' || 'b'` is `ab`
    /// (UTF-16le), an unpaired surrogate stays one, and an odd last byte is
    /// dropped.
    ///
    /// # Errors
    ///
    /// [`TooBig`](fsqlite_error::FrankenError::TooBig) when the result would
    /// be longer than [`MAX_LENGTH`](crate::limits::MAX_LENGTH), checked
    /// before anything is allocated, as OP_Concat does.
    pub fn sql_concat(&self, rhs: &Self, encoding: TextEncoding) -> fsqlite_error::Result<Self> {
        if self.is_null() || rhs.is_null() {
            return Ok(Self::Null);
        }
        self.check_concat_length(rhs)?;
        Ok(self.concat_non_null(rhs, encoding))
    }

    /// OP_Concat's SQLITE_TOOBIG test: the summed text bytes of both operands
    /// against [`MAX_LENGTH`](crate::limits::MAX_LENGTH).
    fn check_concat_length(&self, rhs: &Self) -> fsqlite_error::Result<()> {
        check_rendered_length([self, rhs].into_iter(), 0)
    }

    /// The byte length of this value's text rendering, as `||` and concat()
    /// append it: TEXT and BLOB bytes as stored, a number's decimal text, and
    /// 0 for NULL.
    #[must_use]
    pub fn rendered_text_len(&self) -> u64 {
        match self {
            Self::Null | Self::Text(_) | Self::Blob(_) => self.rendered_text_len_bound(),
            Self::Integer(value) => {
                let mut digits = [0_u8; I64_DECIMAL_MAX_LEN];
                write_i64_decimal(*value, &mut digits).len() as u64
            }
            Self::Float(_) => self.to_text().len() as u64,
        }
    }

    /// An upper bound on [`rendered_text_len`](Self::rendered_text_len) that
    /// never renders a number: exact for NULL, TEXT and BLOB, and
    /// [`NUMBER_TEXT_MAX_LEN`] for a number.
    #[must_use]
    pub fn rendered_text_len_bound(&self) -> u64 {
        match self {
            Self::Null => 0,
            Self::Text(text) => text.as_bytes_direct().len() as u64,
            Self::Blob(bytes) => bytes.len() as u64,
            Self::Integer(_) | Self::Float(_) => NUMBER_TEXT_MAX_LEN,
        }
    }

    /// sqlite3VdbeMemSetStr's SQLITE_TOOBIG test, which every function
    /// result passes: a TEXT or BLOB longer than
    /// [`MAX_LENGTH`](crate::limits::MAX_LENGTH) bytes. A function whose
    /// builder checks before allocating (`||`, hex, quote, group_concat)
    /// refuses earlier and at its own boundary; this is the backstop for the
    /// rest, JSON's results among them (bd-0f4rg).
    ///
    /// # Errors
    ///
    /// [`TooBig`](fsqlite_error::FrankenError::TooBig) past the limit.
    pub fn check_max_length(&self) -> fsqlite_error::Result<()> {
        match self {
            Self::Text(_) | Self::Blob(_) => {
                crate::limits::check_max_length(self.rendered_text_len_bound())
            }
            Self::Null | Self::Integer(_) | Self::Float(_) => Ok(()),
        }
    }

    /// `self || rhs` for two non-NULL operands whose result is within the
    /// length limit.
    fn concat_non_null(&self, rhs: &Self, encoding: TextEncoding) -> Self {
        let byte_exact = |v: &Self| match v {
            Self::Blob(_) => true,
            Self::Text(t) => t.bytes_beyond_str().is_some(),
            _ => false,
        };
        if byte_exact(self) || byte_exact(rhs) {
            let left = self.text_bytes_in(encoding);
            let right = rhs.text_bytes_in(encoding);
            let mut bytes = Vec::with_capacity(left.len() + right.len());
            bytes.extend_from_slice(&left);
            bytes.extend_from_slice(&right);
            return Self::Text(SmallText::from_record_text_bytes(&bytes, encoding));
        }
        // Both operands render as valid UTF-8. A TEXT or INTEGER pair whose
        // result fits inline is built in place: no String for the integer's
        // digits or for the result, and no UTF-8 check of a part that is
        // already known to be valid (`'row-' || id` cost ~600 instructions a
        // row through the String path below).
        let mut left_digits = [0_u8; I64_DECIMAL_MAX_LEN];
        let mut right_digits = [0_u8; I64_DECIMAL_MAX_LEN];
        if let (Some(left), Some(right)) = (
            self.concat_operand_utf8(&mut left_digits),
            rhs.concat_operand_utf8(&mut right_digits),
        ) && let Some(text) = SmallText::inline_concat_utf8(left, right)
        {
            return Self::Text(text);
        }
        // Concatenate as `str`.
        match (self, rhs) {
            (Self::Text(l), Self::Text(r)) => {
                let mut s = String::with_capacity(l.len() + r.len());
                s.push_str(l);
                s.push_str(r);
                Self::Text(s.into())
            }
            (Self::Text(l), r) => {
                let r = r.to_text();
                let mut s = String::with_capacity(l.len() + r.len());
                s.push_str(l);
                s.push_str(&r);
                Self::Text(s.into())
            }
            (l, Self::Text(r)) => {
                let mut s = l.to_text();
                s.push_str(r);
                Self::Text(s.into())
            }
            (l, r) => {
                let mut s = l.to_text();
                s.push_str(&r.to_text());
                Self::Text(s.into())
            }
        }
    }

    /// The bytes `||` takes from this value in a database of `encoding`: a
    /// BLOB's own, and a TEXT's or a number's text in that encoding.
    fn text_bytes_in(&self, encoding: TextEncoding) -> Cow<'_, [u8]> {
        match self {
            Self::Text(text) => text.to_record_text_bytes(encoding),
            Self::Integer(_) | Self::Float(_) => {
                let text = SmallText::from(self.to_text());
                Cow::Owned(text.to_record_text_bytes(encoding).into_owned())
            }
            Self::Null | Self::Blob(_) => self.text_bytes(),
        }
    }

    /// The UTF-8 bytes `||` takes from a valid-UTF-8 TEXT (its stored bytes)
    /// or an INTEGER (its decimal digits, written into `digits`). `None` for
    /// every other value.
    fn concat_operand_utf8<'a>(
        &'a self,
        digits: &'a mut [u8; I64_DECIMAL_MAX_LEN],
    ) -> Option<&'a [u8]> {
        match self {
            Self::Text(text) if text.is_valid_utf8() => Some(text.as_bytes_direct()),
            Self::Integer(value) => Some(write_i64_decimal(*value, digits)),
            _ => None,
        }
    }

    /// Convert to NUMERIC using SQLite CAST semantics rather than affinity.
    ///
    /// Unlike NUMERIC affinity, CAST always produces a numeric storage class for
    /// text/blob input, using the longest leading numeric prefix or `0` when no
    /// numeric prefix exists.
    #[must_use]
    pub fn cast_to_numeric(&self) -> Self {
        match self {
            Self::Null => Self::Null,
            Self::Integer(i) => Self::Integer(*i),
            Self::Float(f) => Self::Float(*f),
            Self::Text(s) => cast_text_prefix_to_numeric(s),
            Self::Blob(b) => cast_text_prefix_to_numeric(&String::from_utf8_lossy(b)),
        }
    }

    /// Returns the SQLite `typeof()` string for this value.
    ///
    /// Matches C sqlite3: "null", "integer", "real", "text", or "blob".
    pub const fn typeof_str(&self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Integer(_) => "integer",
            Self::Float(_) => "real",
            Self::Text(_) => "text",
            Self::Blob(_) => "blob",
        }
    }

    /// Returns the SQLite `length()` result for this value.
    ///
    /// - NULL → NULL (represented as None)
    /// - TEXT → character count
    /// - BLOB → byte count
    /// - INTEGER/REAL → character count of text representation
    pub fn sql_length(&self) -> Option<i64> {
        match self {
            Self::Null => None,
            Self::Text(s) => Some(i64::try_from(s.chars().count()).unwrap_or(i64::MAX)),
            Self::Blob(b) => Some(i64::try_from(b.len()).unwrap_or(i64::MAX)),
            Self::Integer(_) | Self::Float(_) => {
                let t = self.to_text();
                Some(i64::try_from(t.chars().count()).unwrap_or(i64::MAX))
            }
        }
    }

    /// Check equality for UNIQUE constraint purposes.
    ///
    /// In SQLite, NULL != NULL for uniqueness: if either value is NULL, the
    /// result is `false` (they are never considered duplicates). Non-NULL values
    /// compare by storage class ordering (same as `PartialEq`).
    pub fn unique_eq(&self, other: &Self) -> bool {
        if self.is_null() || other.is_null() {
            return false;
        }
        matches!(self.partial_cmp(other), Some(Ordering::Equal))
    }

    /// Convert a floating-point arithmetic result into a SQLite value.
    ///
    /// SQLite does not surface NaN; NaN is normalized to NULL while ±Inf remain REAL.
    fn float_result_or_null(result: f64) -> Self {
        if result.is_nan() {
            Self::Null
        } else {
            Self::Float(result)
        }
    }

    /// Whether this value has an integer numeric prefix: an Integer, or
    /// Text/Blob whose SQLite numeric prefix parses as an `i64`. Float, Null and
    /// text with no numeric prefix are not.
    ///
    /// This is not arithmetic's operand type: there non-numeric text counts as
    /// integer 0 (see [`Self::is_float_numeric_type`]).
    #[inline]
    pub fn is_integer_numeric_type(&self) -> bool {
        fn text_is_integer_numeric_type(s: &str) -> bool {
            let trimmed = trim_sqlite_ascii_whitespace(s);
            let end = scan_numeric_prefix(trimmed.as_bytes());
            end > 0 && trimmed[..end].parse::<i64>().is_ok()
        }

        match self {
            Self::Integer(_) => true,
            Self::Float(_) | Self::Null => false,
            Self::Text(s) => text_is_integer_numeric_type(s),
            Self::Blob(b) => text_is_integer_numeric_type(&String::from_utf8_lossy(b)),
        }
    }

    /// Arithmetic's operand type, as C SQLite's `numericType()` decides it:
    /// true (REAL) for a Float, or Text/Blob whose numeric prefix is REAL
    /// syntax or lies outside the `i64` range; false (INTEGER) otherwise.
    /// Non-numeric text/blob is NOT float: it coerces to integer 0 in every
    /// arithmetic opcode (`+ - * / %`). Arithmetic must promote overflowing
    /// integer text to REAL instead of using the saturating INTEGER conversion.
    /// A whole integer before a NUL is REAL too (bd-x7ysp): `computeNumericType`
    /// takes INTEGER for a well-formed number only when `sqlite3Atoi64`, which
    /// reads past the NUL, finds nothing after it.
    #[inline]
    pub fn is_float_numeric_type(&self) -> bool {
        fn text_is_float(s: &str) -> bool {
            let (head, nul_tail) = split_at_first_nul(s);
            let trimmed = trim_sqlite_ascii_whitespace(head);
            let end = scan_numeric_prefix(trimmed.as_bytes());
            end > 0
                && (trimmed[..end].parse::<i64>().is_err() || (nul_tail && end == trimmed.len()))
        }
        match self {
            Self::Float(_) => true,
            Self::Integer(_) | Self::Null => false,
            Self::Text(s) => text_is_float(s),
            Self::Blob(b) => text_is_float(&String::from_utf8_lossy(b)),
        }
    }

    /// Add two values following SQLite's overflow semantics.
    ///
    /// - Integer + Integer: checked add; overflows promote to REAL.
    /// - Any REAL operand: float addition.
    /// - NULL propagates (NULL + x = NULL).
    /// - Text/Blob coerced via `numericType()`: if both parse as integer,
    ///   integer math is used (SQLite VDBE:1932-1934).
    #[inline(always)]
    #[allow(clippy::inline_always)]
    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn sql_add(&self, other: &Self) -> Self {
        match (self, other) {
            (Self::Null, _) | (_, Self::Null) => Self::Null,
            (Self::Integer(a), Self::Integer(b)) => match a.checked_add(*b) {
                Some(result) => Self::Integer(result),
                None => Self::float_result_or_null(*a as f64 + *b as f64),
            },
            // If neither operand is a float-type (i.e. both are integer,
            // integer-text, or non-numeric text/blob), use integer arithmetic.
            // Non-numeric text like "hello" coerces to integer 0, not float 0.0.
            _ if !self.is_float_numeric_type() && !other.is_float_numeric_type() => {
                let a = self.to_integer();
                let b = other.to_integer();
                match a.checked_add(b) {
                    Some(result) => Self::Integer(result),
                    None => Self::float_result_or_null(a as f64 + b as f64),
                }
            }
            _ => Self::float_result_or_null(self.to_float() + other.to_float()),
        }
    }

    /// Subtract two values following SQLite's overflow semantics.
    ///
    /// Integer - Integer with overflow promotes to REAL.
    #[inline(always)]
    #[allow(clippy::inline_always)]
    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn sql_sub(&self, other: &Self) -> Self {
        match (self, other) {
            (Self::Null, _) | (_, Self::Null) => Self::Null,
            (Self::Integer(a), Self::Integer(b)) => match a.checked_sub(*b) {
                Some(result) => Self::Integer(result),
                None => Self::float_result_or_null(*a as f64 - *b as f64),
            },
            _ if !self.is_float_numeric_type() && !other.is_float_numeric_type() => {
                let a = self.to_integer();
                let b = other.to_integer();
                match a.checked_sub(b) {
                    Some(result) => Self::Integer(result),
                    None => Self::float_result_or_null(a as f64 - b as f64),
                }
            }
            _ => Self::float_result_or_null(self.to_float() - other.to_float()),
        }
    }

    /// Multiply two values following SQLite's overflow semantics.
    ///
    /// Integer * Integer with overflow promotes to REAL.
    #[inline(always)]
    #[allow(clippy::inline_always)]
    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn sql_mul(&self, other: &Self) -> Self {
        match (self, other) {
            (Self::Null, _) | (_, Self::Null) => Self::Null,
            (Self::Integer(a), Self::Integer(b)) => match a.checked_mul(*b) {
                Some(result) => Self::Integer(result),
                None => Self::float_result_or_null(*a as f64 * *b as f64),
            },
            (Self::Integer(a), Self::Float(b)) => Self::float_result_or_null(*a as f64 * *b),
            (Self::Float(a), Self::Integer(b)) => Self::float_result_or_null(*a * *b as f64),
            (Self::Float(a), Self::Float(b)) => Self::float_result_or_null(*a * *b),
            _ if !self.is_float_numeric_type() && !other.is_float_numeric_type() => {
                let a = self.to_integer();
                let b = other.to_integer();
                match a.checked_mul(b) {
                    Some(result) => Self::Integer(result),
                    None => Self::float_result_or_null(a as f64 * b as f64),
                }
            }
            _ => Self::float_result_or_null(self.to_float() * other.to_float()),
        }
    }

    /// Unary minus on a computed value, as SQLite evaluates `0 - x`. Text and
    /// blobs are numerified the way arithmetic numerifies them (`-'12abc'`
    /// is -12, `-'[1]'` is 0, `-'1e3x'` is -1000.0), NULL stays NULL, and
    /// `-i64::MIN` becomes REAL. The evaluators outside the VDBE share this
    /// so they agree with it (bd-inebh). Both signs of REAL zero give +0.0.
    /// A signed literal like `-0.0` is handled while the AST is available.
    #[must_use]
    pub fn sql_negate(&self) -> Self {
        Self::Integer(0).sql_sub(self)
    }

    /// Divide following SQLite's `OP_Divide`: NULL if either operand is NULL
    /// or the divisor is zero. When both operands are integer-typed by
    /// [`Self::is_float_numeric_type`] (text with no numeric prefix counts as
    /// integer 0, bd-5lrpw), the division truncates toward zero and
    /// `i64::MIN / -1` is promoted to REAL; otherwise it is REAL division. A
    /// NaN result is NULL.
    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn sql_div(&self, divisor: &Self) -> Self {
        if self.is_null() || divisor.is_null() {
            return Self::Null;
        }
        if !self.is_float_numeric_type() && !divisor.is_float_numeric_type() {
            let a = self.to_integer();
            let b = divisor.to_integer();
            if b == 0 {
                return Self::Null;
            }
            return match a.checked_div(b) {
                Some(result) => Self::Integer(result),
                None => Self::float_result_or_null(a as f64 / b as f64),
            };
        }
        let b = divisor.to_float();
        if b == 0.0 {
            return Self::Null;
        }
        Self::float_result_or_null(self.to_float() / b)
    }

    /// Remainder following SQLite's `OP_Remainder`: NULL if either operand is
    /// NULL or the integer divisor is zero. Both operands are converted to
    /// integers; the result is INTEGER when both are integer-typed (the rule of
    /// [`Self::sql_div`]) and REAL otherwise. `i64::MIN % -1` is 0.
    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn sql_rem(&self, divisor: &Self) -> Self {
        if self.is_null() || divisor.is_null() {
            return Self::Null;
        }
        let a = self.to_integer();
        let b = divisor.to_integer();
        if b == 0 {
            return Self::Null;
        }
        let result = a.checked_rem(b).unwrap_or_default();
        if !self.is_float_numeric_type() && !divisor.is_float_numeric_type() {
            Self::Integer(result)
        } else {
            Self::Float(result as f64)
        }
    }

    /// The sort order key for NULL values (SQLite sorts NULLs first).
    const fn sort_class(&self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Integer(_) | Self::Float(_) => 1,
            Self::Text(_) => 2,
            Self::Blob(_) => 3,
        }
    }
}

/// Check if two composite UNIQUE keys are duplicates (SQLite NULL semantics).
///
/// Returns `true` only if ALL corresponding components are non-NULL and equal.
/// If ANY component in either key is NULL, the keys are NOT duplicates (per
/// SQLite's NULL != NULL rule for UNIQUE constraints).
///
/// Both slices must have the same length (panics otherwise).
pub fn unique_key_duplicates(a: &[SqliteValue], b: &[SqliteValue]) -> bool {
    assert_eq!(a.len(), b.len(), "UNIQUE key columns must match");
    a.iter().zip(b.iter()).all(|(va, vb)| va.unique_eq(vb))
}

/// Match a string against a SQL LIKE pattern with SQLite semantics.
///
/// - `%` matches zero or more characters.
/// - `_` matches exactly one character.
/// - Case-insensitive for ASCII A-Z only (no Unicode case folding without ICU).
/// - `escape` optionally specifies the escape character for literal `%`/`_`.
pub fn sql_like(pattern: &str, text: &str, escape: Option<char>) -> bool {
    sql_like_cased(pattern, text, escape, false)
}

/// Match a string against a SQL LIKE pattern, honoring the connection's
/// `PRAGMA case_sensitive_like` setting.
///
/// When `case_sensitive` is `false` (the default) this is identical to
/// [`sql_like`]: ASCII case is folded. When `case_sensitive` is `true`
/// (`PRAGMA case_sensitive_like = ON`) the literal portions of the pattern are
/// matched byte-exact — wildcards (`%`, `_`) still behave the same.
#[must_use]
pub fn sql_like_cased(
    pattern: &str,
    text: &str,
    escape: Option<char>,
    case_sensitive: bool,
) -> bool {
    if let Some((kind, literal)) = classify_sql_like_fast_path(pattern, escape) {
        return sql_like_fast_path_matches_cased(kind, literal, text, case_sensitive);
    }
    let pattern = text_before_nul(pattern);
    let text = text_before_nul(text);
    // SQLite's likeFunc: an ESCAPE character that is also `%` or `_` takes
    // that wildcard's place, so the wildcard is off.
    let syntax = PatternSyntax {
        match_all: (escape != Some('%')).then_some('%'),
        match_one: (escape != Some('_')).then_some('_'),
        escape,
        classes: false,
    };
    pattern_tokens_match(&tokenize_pattern(pattern, syntax), text, !case_sensitive)
}

/// Match a string against a SQL GLOB pattern with SQLite semantics.
///
/// `*` matches any run of characters, `?` any one character and `[...]` one
/// character of a class read by SQLite's rules (`^` inverts, a leading `]` is
/// a member, `X-Y` is a range); every comparison is case-sensitive.
#[must_use]
pub fn sql_glob(pattern: &str, text: &str) -> bool {
    let syntax = PatternSyntax {
        match_all: Some('*'),
        match_one: Some('?'),
        escape: None,
        classes: true,
    };
    pattern_tokens_match(
        &tokenize_pattern(text_before_nul(pattern), syntax),
        text_before_nul(text),
        false,
    )
}

/// `text` up to its first NUL.
///
/// SQLite's LIKE and GLOB read their pattern, string and ESCAPE as C strings
/// (`sqlite3_value_text`), so a TEXT value with an embedded NUL matches as if
/// it ended there (bd-7h6sa). The pattern length limit still counts the whole
/// value.
#[must_use]
pub fn text_before_nul(text: &str) -> &str {
    memchr(0, text.as_bytes()).map_or(text, |end| &text[..end])
}

/// Whether a LIKE or GLOB pattern of `pattern_bytes` bytes is longer than
/// SQLite allows (`SQLITE_MAX_LIKE_PATTERN_LENGTH`, 50000): `like()` and
/// `glob()` refuse it as "LIKE or GLOB pattern too complex".
#[must_use]
pub const fn sql_pattern_too_long(pattern_bytes: usize) -> bool {
    pattern_bytes > crate::limits::MAX_LIKE_PATTERN_LENGTH as usize
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SqlLikeFastPathKind {
    MatchAll,
    Exact,
    Prefix,
    Suffix,
    Contains,
}

impl SqlLikeFastPathKind {
    #[must_use]
    pub const fn opcode_tag(self) -> i32 {
        match self {
            Self::MatchAll => 0,
            Self::Exact => 1,
            Self::Prefix => 2,
            Self::Suffix => 3,
            Self::Contains => 4,
        }
    }

    #[must_use]
    pub const fn from_opcode_tag(tag: i32) -> Option<Self> {
        match tag {
            0 => Some(Self::MatchAll),
            1 => Some(Self::Exact),
            2 => Some(Self::Prefix),
            3 => Some(Self::Suffix),
            4 => Some(Self::Contains),
            _ => None,
        }
    }
}

#[must_use]
pub fn sql_like_fast_path_matches(kind: SqlLikeFastPathKind, literal: &str, text: &str) -> bool {
    sql_like_fast_path_matches_cased(kind, literal, text, false)
}

/// Like [`sql_like_fast_path_matches`] but honoring `case_sensitive`.
///
/// When `case_sensitive` is `true` the literal is compared byte-exact
/// (`PRAGMA case_sensitive_like = ON`); otherwise ASCII case is folded.
///
/// `literal` comes from [`classify_sql_like_fast_path`], so it holds no NUL;
/// `text` is matched up to its first NUL, as SQLite reads it (bd-7h6sa). A
/// prefix needs no scan for that NUL: a NUL-free literal that starts `text`
/// also starts the part before its first NUL.
#[must_use]
pub fn sql_like_fast_path_matches_cased(
    kind: SqlLikeFastPathKind,
    literal: &str,
    text: &str,
    case_sensitive: bool,
) -> bool {
    match kind {
        SqlLikeFastPathKind::MatchAll => true,
        SqlLikeFastPathKind::Exact => {
            // The literal, alone or followed by a NUL.
            let (literal, text) = (literal.as_bytes(), text.as_bytes());
            let Some(head) = text.get(..literal.len()) else {
                return false;
            };
            text.get(literal.len()).is_none_or(|&byte| byte == 0)
                && if case_sensitive {
                    head == literal
                } else {
                    ascii_ci_eq_bytes(literal, head)
                }
        }
        SqlLikeFastPathKind::Prefix => {
            if case_sensitive {
                text.as_bytes().starts_with(literal.as_bytes())
            } else {
                ascii_ci_starts_with(text, literal)
            }
        }
        SqlLikeFastPathKind::Suffix => {
            let text = text_before_nul(text);
            if case_sensitive {
                text.as_bytes().ends_with(literal.as_bytes())
            } else {
                ascii_ci_ends_with(text, literal)
            }
        }
        SqlLikeFastPathKind::Contains => {
            let text = text_before_nul(text);
            if case_sensitive {
                literal.is_empty() || memmem::find(text.as_bytes(), literal.as_bytes()).is_some()
            } else {
                ascii_ci_contains(text, literal)
            }
        }
    }
}

/// Reusable matcher for simple LIKE patterns classified by `classify_sql_like_fast_path`.
pub struct SqlLikeFastPathMatcher<'a> {
    kind: SqlLikeFastPathKind,
    literal: &'a str,
    contains_finder: Option<memmem::Finder<'a>>,
    case_sensitive: bool,
}

impl<'a> SqlLikeFastPathMatcher<'a> {
    #[must_use]
    pub fn new(kind: SqlLikeFastPathKind, literal: &'a str) -> Self {
        Self::new_cased(kind, literal, false)
    }

    /// Build a matcher honoring `case_sensitive` (`PRAGMA case_sensitive_like`).
    #[must_use]
    pub fn new_cased(kind: SqlLikeFastPathKind, literal: &'a str, case_sensitive: bool) -> Self {
        let contains_finder = (kind == SqlLikeFastPathKind::Contains && !literal.is_empty())
            .then(|| memmem::Finder::new(literal.as_bytes()));
        Self {
            kind,
            literal,
            contains_finder,
            case_sensitive,
        }
    }

    #[must_use]
    pub fn matches(&self, text: &str) -> bool {
        if let (SqlLikeFastPathKind::Contains, Some(finder)) = (self.kind, &self.contains_finder) {
            let text_bytes = text_before_nul(text).as_bytes();
            let needle_bytes = self.literal.as_bytes();
            if needle_bytes.len() > text_bytes.len() {
                return false;
            }
            if finder.find(text_bytes).is_some() {
                return true;
            }
            // A byte-exact substring (the finder above) is the *only* match when
            // the connection's LIKE is case-sensitive; otherwise fall back to the
            // ASCII-case-folded scan.
            if self.case_sensitive {
                return false;
            }
            return ascii_ci_contains_folded_scan(text_bytes, needle_bytes);
        }
        sql_like_fast_path_matches_cased(self.kind, self.literal, text, self.case_sensitive)
    }
}

#[must_use]
pub fn classify_sql_like_fast_path(
    pattern: &str,
    escape: Option<char>,
) -> Option<(SqlLikeFastPathKind, &str)> {
    // A pattern over SQLite's length limit takes no fast path, so it reaches
    // like(), which refuses it (bd-6lhtj). Nor does one holding a NUL, which
    // the general matcher reads as ending there (bd-7h6sa).
    if escape.is_some()
        || pattern.contains('_')
        || sql_pattern_too_long(pattern.len())
        || memchr(0, pattern.as_bytes()).is_some()
    {
        return None;
    }
    if !pattern.contains('%') {
        return Some((SqlLikeFastPathKind::Exact, pattern));
    }
    if pattern.chars().all(|ch| ch == '%') {
        return Some((SqlLikeFastPathKind::MatchAll, ""));
    }

    let trimmed_start = pattern.trim_start_matches('%');
    let trimmed_end = pattern.trim_end_matches('%');
    if pattern.starts_with('%') && pattern.ends_with('%') {
        let core = trimmed_start.trim_end_matches('%');
        if core.is_empty() {
            return Some((SqlLikeFastPathKind::MatchAll, ""));
        }
        if !core.contains('%') {
            return Some((SqlLikeFastPathKind::Contains, core));
        }
    }
    if !pattern.starts_with('%') && trimmed_end.len() < pattern.len() && !trimmed_end.contains('%')
    {
        return Some((SqlLikeFastPathKind::Prefix, trimmed_end));
    }
    if !pattern.ends_with('%')
        && trimmed_start.len() < pattern.len()
        && !trimmed_start.contains('%')
    {
        return Some((SqlLikeFastPathKind::Suffix, trimmed_start));
    }
    None
}

/// How a LIKE or GLOB pattern reads: SQLite's `struct compareInfo` with the
/// `matchOther` character of its `patternCompare`.
#[derive(Clone, Copy)]
struct PatternSyntax {
    /// `%` or `*`: any run of characters (`None` when `%` is LIKE's ESCAPE).
    match_all: Option<char>,
    /// `_` or `?`: any one character (`None` when `_` is LIKE's ESCAPE).
    match_one: Option<char>,
    /// LIKE's ESCAPE character: the character after it is a literal.
    escape: Option<char>,
    /// GLOB: `[` opens a character class.
    classes: bool,
}

/// One element of a LIKE or GLOB pattern.
#[derive(Debug, PartialEq, Eq)]
enum PatternToken {
    /// `%` or `*`; a run of them reads as one.
    AnyRun,
    /// `_` or `?`.
    AnyOne,
    /// A character matched by value, ASCII case folded when the comparison is
    /// case-insensitive.
    Literal(char),
    /// A GLOB `[...]` class: one character that is (or with `^`, is not) among
    /// `members` or inside one of `ranges`.
    Class {
        members: Vec<char>,
        ranges: Vec<(char, char)>,
        inverted: bool,
    },
    /// A trailing ESCAPE or a `[` class the pattern ends inside: it matches no
    /// character, so the pattern matches nothing, as in SQLite.
    Never,
}

/// Read `pattern` as SQLite's `patternCompare` reads it (bd-6lhtj).
fn tokenize_pattern(pattern: &str, syntax: PatternSyntax) -> Vec<PatternToken> {
    let mut tokens = Vec::new();
    let mut chars = pattern.chars().peekable();
    while let Some(c) = chars.next() {
        let token = if Some(c) == syntax.match_all {
            if tokens.last() == Some(&PatternToken::AnyRun) {
                continue;
            }
            PatternToken::AnyRun
        } else if Some(c) == syntax.escape {
            chars
                .next()
                .map_or(PatternToken::Never, PatternToken::Literal)
        } else if syntax.classes && c == '[' {
            read_glob_class(&mut chars)
        } else if Some(c) == syntax.match_one {
            PatternToken::AnyOne
        } else {
            PatternToken::Literal(c)
        };
        tokens.push(token);
    }
    tokens
}

/// Read a GLOB `[...]` class after its `[`, by SQLite's rules: a leading `^`
/// inverts it and a `]` first (after any `^`) is a member; `X-Y` is a range
/// when `X` is a member read just before it (not a range's end, nor that
/// leading `]`) and `Y` is neither `]` nor the pattern's end, and `X` is also a
/// member by itself, so `[5-0]` matches `5`; any other `-` is a member. A class
/// the pattern ends inside matches nothing.
fn read_glob_class(chars: &mut std::iter::Peekable<std::str::Chars<'_>>) -> PatternToken {
    let mut members = Vec::new();
    let mut ranges = Vec::new();
    let mut next = chars.next();
    let inverted = next == Some('^');
    if inverted {
        next = chars.next();
    }
    if next == Some(']') {
        members.push(']');
        next = chars.next();
    }
    let mut prior = None;
    loop {
        match next {
            None => return PatternToken::Never,
            Some(']') => break,
            Some('-')
                if prior.is_some() && chars.peek().is_some_and(|&following| following != ']') =>
            {
                if let (Some(low), Some(high)) = (prior.take(), chars.next()) {
                    ranges.push((low, high));
                }
            }
            Some(member) => {
                members.push(member);
                prior = Some(member);
            }
        }
        next = chars.next();
    }
    PatternToken::Class {
        members,
        ranges,
        inverted,
    }
}

/// Whether `token` (not `%` / `*`) accepts the character `ch`.
fn pattern_token_accepts(token: &PatternToken, ch: char, fold_ascii_case: bool) -> bool {
    match token {
        PatternToken::AnyOne => true,
        PatternToken::Literal(literal) => {
            *literal == ch
                || (fold_ascii_case && literal.is_ascii() && literal.eq_ignore_ascii_case(&ch))
        }
        PatternToken::Class {
            members,
            ranges,
            inverted,
        } => {
            let inside =
                members.contains(&ch) || ranges.iter().any(|&(low, high)| low <= ch && ch <= high);
            inside != *inverted
        }
        PatternToken::AnyRun | PatternToken::Never => false,
    }
}

/// Whether all of `text` matches `tokens`. Matching is greedy and backtracks
/// only to the latest `%` / `*`: once the rest of the pattern fails at every
/// place after a wildcard, moving an earlier wildcard cannot help, the pruning
/// SQLite's `patternCompare` gets from `SQLITE_NOWILDCARDMATCH`. The answer is
/// the same in time proportional to the pattern's length times the text's,
/// where trying every place for every wildcard was exponential in the number
/// of wildcards (bd-6lhtj).
fn pattern_tokens_match(tokens: &[PatternToken], text: &str, fold_ascii_case: bool) -> bool {
    let mut token_at = 0;
    let mut text_at = 0;
    // After the latest wildcard: the token that follows it, and the text
    // offset where the wildcard's run currently ends.
    let mut resume: Option<(usize, usize)> = None;
    loop {
        match tokens.get(token_at) {
            Some(PatternToken::AnyRun) => {
                token_at += 1;
                resume = Some((token_at, text_at));
                continue;
            }
            Some(token) => {
                if let Some(ch) = text[text_at..].chars().next()
                    && pattern_token_accepts(token, ch, fold_ascii_case)
                {
                    token_at += 1;
                    text_at += ch.len_utf8();
                    continue;
                }
            }
            None if text_at == text.len() => return true,
            None => {}
        }
        // A mismatch: the latest wildcard's run takes one more character.
        let Some((after_wildcard, run_end)) = resume else {
            return false;
        };
        let Some(ch) = text[run_end..].chars().next() else {
            return false;
        };
        let run_end = run_end + ch.len_utf8();
        resume = Some((after_wildcard, run_end));
        token_at = after_wildcard;
        text_at = run_end;
    }
}

#[inline]
fn ascii_fold_byte(byte: u8) -> u8 {
    byte.to_ascii_lowercase()
}

#[inline]
fn ascii_ci_eq_byte(left: u8, right: u8) -> bool {
    left == right || ((left ^ right) == 0x20 && left.is_ascii_alphabetic())
}

fn ascii_ci_eq_bytes(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut idx = 0;
    while idx < left.len() {
        if !ascii_ci_eq_byte(left[idx], right[idx]) {
            return false;
        }
        idx += 1;
    }
    true
}

fn ascii_ci_starts_with(text: &str, prefix: &str) -> bool {
    let text = text.as_bytes();
    let prefix = prefix.as_bytes();
    text.len() >= prefix.len() && ascii_ci_eq_bytes(&text[..prefix.len()], prefix)
}

fn ascii_ci_ends_with(text: &str, suffix: &str) -> bool {
    let text = text.as_bytes();
    let suffix = suffix.as_bytes();
    text.len() >= suffix.len() && ascii_ci_eq_bytes(&text[text.len() - suffix.len()..], suffix)
}

fn ascii_ci_contains(text: &str, needle: &str) -> bool {
    let text = text.as_bytes();
    let needle = needle.as_bytes();
    if needle.is_empty() {
        return true;
    }
    if needle.len() > text.len() {
        return false;
    }
    if memmem::find(text, needle).is_some() {
        return true;
    }

    ascii_ci_contains_folded_scan(text, needle)
}

fn ascii_ci_contains_folded_scan(text: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() {
        return true;
    }
    if needle.len() > text.len() {
        return false;
    }
    let max_start = text.len() - needle.len();
    let first = needle[0];
    let first_folded = ascii_fold_byte(first);
    let first_alt = if first.is_ascii_alphabetic() {
        first_folded.to_ascii_uppercase()
    } else {
        first_folded
    };
    let mut start = 0;
    while start <= max_start {
        let rel = if first_folded == first_alt {
            memchr(first_folded, &text[start..=max_start])
        } else {
            memchr2(first_folded, first_alt, &text[start..=max_start])
        };
        let Some(rel) = rel else {
            break;
        };
        start += rel;
        if ascii_ci_eq_bytes(&text[start + 1..start + needle.len()], &needle[1..]) {
            return true;
        }
        start += 1;
    }
    false
}

/// Accumulator for SQL `sum()` aggregate with SQLite overflow semantics.
///
/// Unlike expression arithmetic (which promotes to REAL on overflow), `sum()`
/// raises an error on integer overflow only if all non-NULL inputs remain in
/// the integer accumulator. A later REAL input suppresses the overflow error
/// and returns the approximate REAL sum, matching C sqlite3 behavior.
#[derive(Debug, Clone)]
pub struct SumAccumulator {
    /// Running integer sum (if still in integer mode).
    int_sum: i64,
    /// Running float sum retained in parallel so a later REAL input can fall
    /// back without losing an integer that overflowed the exact accumulator.
    float_sum: f64,
    /// KBN compensation error term.
    float_err: f64,
    /// Whether we've seen any non-NULL value.
    has_value: bool,
    /// Whether we're in float mode (any REAL-like input).
    is_float: bool,
    /// Whether an integer overflow occurred (error condition).
    overflow: bool,
}

impl Default for SumAccumulator {
    fn default() -> Self {
        Self::new()
    }
}

/// Kahan-Babuska-Neumaier compensated summation step matching upstream
/// aggregate precision behavior.
#[inline]
fn kbn_step(sum: &mut f64, err: &mut f64, value: f64) {
    let s = *sum;
    let t = s + value;
    if s.abs() > value.abs() {
        *err += (s - t) + value;
    } else {
        *err += (value - t) + s;
    }
    *sum = t;
}

impl SumAccumulator {
    /// Create a new accumulator.
    pub const fn new() -> Self {
        Self {
            int_sum: 0,
            float_sum: 0.0,
            float_err: 0.0,
            has_value: false,
            is_float: false,
            overflow: false,
        }
    }

    /// Add a value to the running sum.
    #[allow(clippy::cast_precision_loss)]
    pub fn accumulate(&mut self, val: &SqliteValue) {
        match val.to_sum_numeric_value() {
            SqliteValue::Null | SqliteValue::Text(_) | SqliteValue::Blob(_) => {}
            SqliteValue::Integer(i) => {
                self.has_value = true;
                if !self.is_float && !self.overflow {
                    match self.int_sum.checked_add(i) {
                        Some(result) => self.int_sum = result,
                        None => self.overflow = true,
                    }
                }
                kbn_step(&mut self.float_sum, &mut self.float_err, i as f64);
            }
            SqliteValue::Float(f) => {
                self.has_value = true;
                self.is_float = true;
                kbn_step(&mut self.float_sum, &mut self.float_err, f);
            }
        }
    }

    /// Finalize the sum. Returns `Err` if integer overflow occurred while the
    /// accumulator stayed integer, `Ok(NULL)` if no non-NULL values were seen,
    /// or the sum value.
    pub fn finish(&self) -> Result<SqliteValue, SumOverflowError> {
        if !self.is_float && self.overflow {
            return Err(SumOverflowError);
        }
        if !self.has_value {
            return Ok(SqliteValue::Null);
        }
        if self.is_float {
            Ok(SqliteValue::Float(self.float_sum + self.float_err))
        } else {
            Ok(SqliteValue::Integer(self.int_sum))
        }
    }
}

/// Error returned when `sum()` encounters integer overflow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SumOverflowError;

impl fmt::Display for SumOverflowError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("integer overflow in sum()")
    }
}

impl fmt::Display for SqliteValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("NULL"),
            Self::Integer(i) => write!(f, "{i}"),
            Self::Float(v) => f.write_str(&format_sqlite_float(*v)),
            Self::Text(s) => write!(f, "'{s}'"),
            Self::Blob(b) => {
                f.write_str("X'")?;
                for byte in b.iter() {
                    write!(f, "{byte:02X}")?;
                }
                f.write_str("'")
            }
        }
    }
}

impl PartialEq for SqliteValue {
    fn eq(&self, other: &Self) -> bool {
        matches!(self.partial_cmp(other), Some(Ordering::Equal))
    }
}

impl Eq for SqliteValue {}

impl PartialOrd for SqliteValue {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Stock SQLite's BINARY order for canonical TEXT of an `encoding` database.
///
/// Stock memcmps the *stored* bytes. UTF-8 is a plain byte compare. UTF-16
/// orders by the code units' stored bytes, which diverges from UTF-8 order for
/// non-ASCII text (UTF-16LE puts `Ā` U+0100 = `00 01` before `é` U+00E9 =
/// `E9 00`; UTF-16BE puts U+E000..U+FFFF after supplementary characters).
/// Bytes that are not valid UTF-8 (byte-preserved raw TEXT) compare as stored.
///
/// Only for canonical values: a record decoded with the byte-preserving UTF-8
/// decoder already holds the stored UTF-16 bytes and must compare them as-is.
#[must_use]
pub fn binary_text_cmp(left: &[u8], right: &[u8], encoding: TextEncoding) -> Ordering {
    let little_endian = match encoding {
        TextEncoding::Utf8 => return left.cmp(right),
        TextEncoding::Utf16le => true,
        TextEncoding::Utf16be => false,
    };
    match (std::str::from_utf8(left), std::str::from_utf8(right)) {
        (Ok(left), Ok(right)) => {
            // memcmp over little-endian unit bytes `[lo, hi]` is numeric order
            // of the byte-swapped unit.
            let stored = |unit: u16| {
                if little_endian {
                    unit.swap_bytes()
                } else {
                    unit
                }
            };
            left.encode_utf16()
                .map(stored)
                .cmp(right.encode_utf16().map(stored))
        }
        _ => left.cmp(right),
    }
}

impl SqliteValue {
    /// [`Ord::cmp`] with TEXT under BINARY collation in the database
    /// `encoding` (see [`binary_text_cmp`]); identical to `cmp` for UTF-8.
    #[must_use]
    pub fn cmp_binary_in(&self, other: &Self, encoding: TextEncoding) -> Ordering {
        match (self, other) {
            (Self::Text(a), Self::Text(b)) if !matches!(encoding, TextEncoding::Utf8) => {
                a.cmp_binary_in(b, encoding)
            }
            _ => self.cmp(other),
        }
    }
}

impl Ord for SqliteValue {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        // SQLite sort order: NULL < numeric < text < blob
        let class_a = self.sort_class();
        let class_b = other.sort_class();

        if class_a != class_b {
            return class_a.cmp(&class_b);
        }

        match (self, other) {
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Integer(a), Self::Integer(b)) => a.cmp(b),
            (Self::Float(a), Self::Float(b)) => a.partial_cmp(b).unwrap_or_else(|| a.total_cmp(b)),
            (Self::Integer(a), Self::Float(b)) => int_float_cmp(*a, *b),
            (Self::Float(a), Self::Integer(b)) => int_float_cmp(*b, *a).reverse(),
            (Self::Text(a), Self::Text(b)) => a.cmp(b),
            (Self::Blob(a), Self::Blob(b)) => a.cmp(b),
            _ => unreachable!(),
        }
    }
}

impl From<i64> for SqliteValue {
    fn from(i: i64) -> Self {
        Self::Integer(i)
    }
}

impl From<i32> for SqliteValue {
    fn from(i: i32) -> Self {
        Self::Integer(i64::from(i))
    }
}

impl From<f64> for SqliteValue {
    fn from(f: f64) -> Self {
        Self::float_result_or_null(f)
    }
}

impl From<String> for SqliteValue {
    fn from(s: String) -> Self {
        // SmallText stores strings ≤ 23 bytes inline without heap allocation.
        // Longer strings use Arc<str> internally.
        Self::Text(SmallText::from_string(s))
    }
}

impl From<&str> for SqliteValue {
    fn from(s: &str) -> Self {
        Self::Text(SmallText::new(s))
    }
}

impl From<Arc<str>> for SqliteValue {
    fn from(s: Arc<str>) -> Self {
        Self::Text(SmallText::from_arc(s))
    }
}

impl From<Vec<u8>> for SqliteValue {
    fn from(b: Vec<u8>) -> Self {
        // Arc::from(Vec<u8>) reuses the Vec's heap buffer via
        // Vec → Box<[u8]> → Arc<[u8]>, avoiding a redundant copy.
        Self::Blob(Arc::from(b))
    }
}

impl From<&[u8]> for SqliteValue {
    fn from(b: &[u8]) -> Self {
        Self::Blob(Arc::from(b))
    }
}

impl From<Arc<[u8]>> for SqliteValue {
    fn from(b: Arc<[u8]>) -> Self {
        Self::Blob(b)
    }
}

impl<T: Into<Self>> From<Option<T>> for SqliteValue {
    fn from(opt: Option<T>) -> Self {
        match opt {
            Some(v) => v.into(),
            None => Self::Null,
        }
    }
}

/// Try to coerce a text string to INTEGER or REAL following SQLite NUMERIC
/// affinity rules. Returns `None` if the text is not a well-formed numeric
/// literal.
///
/// Comparisons under numeric affinity use it too (the VDBE's
/// `coerce_for_comparison`): where it returns an INTEGER for a value stock's
/// `applyNumericAffinity(p, 0)` leaves REAL, the two are numerically equal.
///
/// bd-x7ysp: as `applyNumericAffinity` does, the number is the text before
/// the first NUL. A NUL tail fails `alsoAnInt`'s exact `sqlite3Atoi64` test,
/// so an integer before it takes the double's integer affinity instead
/// (`'7\0'` is 7, `'9223372036854775807\0'` stays REAL).
#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::float_cmp
)]
#[must_use]
pub fn try_coerce_text_to_numeric(s: &str) -> Option<SqliteValue> {
    let (head, nul_tail) = split_at_first_nul(s);
    let trimmed = trim_sqlite_ascii_whitespace(head);
    if trimmed.is_empty() {
        return None;
    }
    // Try integer first (preferred for NUMERIC affinity).
    if !nul_tail && let Ok(i) = trimmed.parse::<i64>() {
        return Some(SqliteValue::Integer(i));
    }
    // Try float. Reject non-finite results (NaN, Infinity) since SQLite
    // does not recognise "nan", "inf", or "infinity" as numeric literals.
    // However, it does recognize literals like "1e999" which evaluate to Inf.
    if let Ok(f) = trimmed.parse::<f64>() {
        if !f.is_finite() {
            let lower = trimmed.to_ascii_lowercase();
            if lower.contains("inf") || lower.contains("nan") {
                return None;
            }
        }
        if let Some(integer) = float_to_affinity_integer(f) {
            return Some(SqliteValue::Integer(integer));
        }
        return Some(SqliteValue::Float(f));
    }
    None
}

/// Compare an integer with a float, preserving precision for large i64 values.
///
/// Matches C SQLite's `sqlite3IntFloatCompare` algorithm. The naive
/// `(i as f64).partial_cmp(&r)` loses precision for |i| > 2^53.
#[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]
pub fn int_float_cmp(i: i64, r: f64) -> Ordering {
    if r.is_nan() {
        // SQLite treats NaN as NULL, and all integers are greater than NULL.
        return Ordering::Greater;
    }
    // If r is out of i64 range, the answer is obvious.
    if r < -9_223_372_036_854_775_808.0 {
        return Ordering::Greater;
    }
    if r >= 9_223_372_036_854_775_808.0 {
        return Ordering::Less;
    }
    // Truncate float to integer and compare integer parts.
    let y = r as i64;
    match i.cmp(&y) {
        Ordering::Less => Ordering::Less,
        Ordering::Greater => Ordering::Greater,
        // Integer parts equal — use float comparison as tiebreaker.
        Ordering::Equal => {
            let s = i as f64;
            s.partial_cmp(&r).unwrap_or(Ordering::Equal)
        }
    }
}

/// Format a floating-point value as text matching SQLite's `%!.17g` behavior.
///
/// SQLite 3.53 and newer default REAL-to-TEXT conversion to 17 significant
/// digits through `sqlite3VdbeMemStringify()`. The `!` flag keeps a decimal
/// point so REAL text stays distinct from INTEGER text, for example `120.0`
/// rather than `120`.
#[must_use]
pub fn format_sqlite_float(f: f64) -> String {
    format_sqlite_float_g(f, SQLITE_FLOAT_SIGNIFICANT_DIGITS)
}

/// Format a floating-point value exactly as SQLite's `%!.<precision>g` does.
///
/// This is a port of `sqlite3FpDecode()` (util.c) feeding the `etGENERIC`
/// branch of `sqlite3_str_vappendf()` (printf.c) for SQLite 3.53+: the exact
/// base-2 to base-10 decode yields 18-19 significant digits, which are rounded
/// to `precision` only when `precision` is smaller than that; trailing zeros are
/// stripped and the `!` flag keeps a decimal point (`1.0`, `1.0e+21`). The
/// `precision == 17` path additionally applies stock's round-trip shortening
/// (`49.47`, not `49.469999999999999`). `precision == 20` is what the `sqlite3`
/// shell's `.mode quote` emits for REAL columns: `0.1` renders as
/// `0.1000000000000000056`, `1e300` as `1.000000000000000052e+300`.
///
/// `precision` is clamped to at least 1 like stock's `%g`.
#[must_use]
pub fn format_sqlite_float_g(f: f64, precision: usize) -> String {
    if f.is_nan() {
        return "NaN".to_owned();
    }
    if f.is_infinite() {
        return if f.is_sign_positive() {
            "Inf".to_owned()
        } else {
            "-Inf".to_owned()
        };
    }
    let precision = precision.max(1);
    let generic_precision = i32::try_from(precision - 1).unwrap_or(i32::MAX);
    render_sqlite_float_decode(
        &sqlite_float_decode(
            f,
            SqliteFloatRounding::Significant(precision),
            SQLITE_FLOAT_MAX_ROUND_DIGITS,
        ),
        generic_precision,
    )
}

const SQLITE_FLOAT_SIGNIFICANT_DIGITS: usize = 17;
const SQLITE_FLOAT_MAX_ROUND_DIGITS: usize = 20;
/// `sqlite3Fp2Convert10()` produces at most this many significant digits;
/// `sqlite3FpDecode()` asks for `iRound + 1` below it and the full 18 at or
/// above it.
const SQLITE_FP2_CONVERT_MAX_DIGITS: usize = 18;
const SQLITE_POWERS_OF_TEN_FIRST: i32 = -348;
const SQLITE_POWERS_OF_TEN_LAST: i32 = 347;

#[derive(Debug)]
struct SqliteFloatDecode {
    digits: Vec<u8>,
    decimal_point: i32,
    negative: bool,
}

/// Render a decoded float with `%g` shaping: `generic_precision` is the
/// requested precision minus one (the number of digits `%g` keeps after the
/// leading one), which also bounds the exponent range rendered in fixed form.
fn render_sqlite_float_decode(decoded: &SqliteFloatDecode, generic_precision: i32) -> String {
    let exponent = decoded.decimal_point - 1;
    if !(-4..=generic_precision).contains(&exponent) {
        return render_sqlite_float_exponential(decoded, exponent, generic_precision);
    }
    render_sqlite_float_fixed(decoded, exponent, generic_precision)
}

fn render_sqlite_float_fixed(
    decoded: &SqliteFloatDecode,
    exponent: i32,
    generic_precision: i32,
) -> String {
    let mut out = String::with_capacity(decoded.digits.len() + 8);
    if decoded.negative {
        out.push('-');
    }

    let mut precision = generic_precision - exponent;
    let mut digit_idx = 0usize;
    let mut e2 = decoded.decimal_point - 1;

    if e2 < 0 {
        out.push('0');
    } else {
        while e2 >= 0 {
            if let Some(&digit) = decoded.digits.get(digit_idx) {
                out.push(char::from(digit));
                digit_idx += 1;
            } else {
                out.push('0');
            }
            e2 -= 1;
        }
    }

    out.push('.');

    if e2 < -1 && precision > 0 {
        let zero_count = (-1 - e2).min(precision);
        for _ in 0..zero_count {
            out.push('0');
        }
        precision -= zero_count;
    }

    if precision > 0 {
        let digits_after_decimal =
            (decoded.digits.len().saturating_sub(digit_idx)).min(precision as usize);
        for &digit in &decoded.digits[digit_idx..digit_idx + digits_after_decimal] {
            out.push(char::from(digit));
        }
    }

    trim_sqlite_float_tail(&mut out);
    out
}

fn render_sqlite_float_exponential(
    decoded: &SqliteFloatDecode,
    exponent: i32,
    generic_precision: i32,
) -> String {
    let mut out = String::with_capacity(decoded.digits.len() + 8);
    if decoded.negative {
        out.push('-');
    }

    let first = decoded.digits.first().copied().unwrap_or(b'0');
    out.push(char::from(first));
    out.push('.');
    let digits_after_decimal = (decoded.digits.len().saturating_sub(1))
        .min(usize::try_from(generic_precision).unwrap_or(0));
    for &digit in decoded.digits.iter().skip(1).take(digits_after_decimal) {
        out.push(char::from(digit));
    }
    trim_sqlite_float_tail(&mut out);

    out.push('e');
    let mut abs_exp = exponent;
    if abs_exp < 0 {
        out.push('-');
        abs_exp = -abs_exp;
    } else {
        out.push('+');
    }
    if abs_exp >= 100 {
        out.push(char::from(b'0' + (abs_exp / 100) as u8));
        abs_exp %= 100;
    }
    out.push(char::from(b'0' + (abs_exp / 10) as u8));
    out.push(char::from(b'0' + (abs_exp % 10) as u8));
    out
}

fn trim_sqlite_float_tail(out: &mut String) {
    while out.ends_with('0') {
        out.pop();
    }
    if out.ends_with('.') {
        out.push('0');
    }
}

/// Decimal rounding requested by SQLite's floating-point format specifier.
#[derive(Debug, Clone, Copy)]
pub enum SqliteFloatRounding {
    /// Significant digits (`%g`, or `%e` precision plus one); zero means one.
    Significant(usize),
    /// Digits after the decimal point (`%f`), including rounding to an integer.
    Fractional(usize),
}

/// Rounded magnitude digits and scientific exponent for SQLite 3.53 `%!`.
///
/// Uses the same binary-to-decimal conversion as [`format_sqlite_float_g`],
/// including its significant-digit limit and 17-digit round-trip shortening.
/// Trailing zeros are removed. Callers apply signs, decimal placement and
/// padding, and omit digits below the requested fractional position.
/// Non-finite values and zero return `(vec![b'0'], 0)`; formatters
/// must handle non-finite spellings separately.
#[must_use]
pub fn sqlite_float_altform2_digits(f: f64, rounding: SqliteFloatRounding) -> (Vec<u8>, i32) {
    sqlite_float_magnitude_digits(f, rounding, SQLITE_FLOAT_MAX_ROUND_DIGITS)
}

/// Rounded magnitude digits and scientific exponent for SQLite printf.
///
/// The requested rounding determines how many digits are initially converted.
/// Plain printf caps subsequent rounding at 16 significant digits, while
/// alternate form 2 uses the full decoder limit.
#[must_use]
pub fn sqlite_float_printf_digits(
    f: f64,
    rounding: SqliteFloatRounding,
    alternate_form2: bool,
) -> (Vec<u8>, i32) {
    let max_round_digits = if alternate_form2 {
        SQLITE_FLOAT_MAX_ROUND_DIGITS
    } else {
        16
    };
    sqlite_float_magnitude_digits(f, rounding, max_round_digits)
}

fn sqlite_float_magnitude_digits(
    f: f64,
    rounding: SqliteFloatRounding,
    max_round_digits: usize,
) -> (Vec<u8>, i32) {
    if !f.is_finite() || f == 0.0 {
        return (vec![b'0'], 0);
    }
    let decoded = sqlite_float_decode(f, rounding, max_round_digits);
    (decoded.digits, decoded.decimal_point - 1)
}

/// Decode once, then round at the significant or fractional decimal position.
fn sqlite_float_decode(
    f: f64,
    rounding: SqliteFloatRounding,
    max_round_digits: usize,
) -> SqliteFloatDecode {
    let negative = f < 0.0;
    let r = if negative { -f } else { f };
    if r == 0.0 {
        return SqliteFloatDecode {
            digits: vec![b'0'],
            decimal_point: 1,
            negative: false,
        };
    }

    let bits = r.to_bits();
    let raw_exponent = ((bits >> 52) & 0x7ff) as i32;
    let mut mantissa = bits & 0x000f_ffff_ffff_ffff;
    let binary_exponent = if raw_exponent == 0 {
        let leading = mantissa.leading_zeros();
        mantissa <<= leading;
        -1074 - leading as i32
    } else {
        mantissa = (mantissa << 11) | (1_u64 << 63);
        raw_exponent - 1086
    };

    // Stock asks the converter for one digit past the rounding point, capped
    // at the 18 it can produce; the cap is where 18-19 digits come from.
    let convert_digits = match rounding {
        SqliteFloatRounding::Significant(want) if want < SQLITE_FP2_CONVERT_MAX_DIGITS => {
            want.max(1) + 1
        }
        SqliteFloatRounding::Significant(_) | SqliteFloatRounding::Fractional(_) => {
            SQLITE_FP2_CONVERT_MAX_DIGITS
        }
    };
    let (decimal, decimal_exponent) = sqlite_fp2_convert10(
        mantissa,
        binary_exponent,
        i32::try_from(convert_digits).expect("convert_digits is at most 18"),
    );
    let mut digits = decimal.to_string().into_bytes();
    let mut digit_count = digits.len();
    let mut decimal_point = digit_count as i32 + decimal_exponent;
    let mut round_at = match rounding {
        SqliteFloatRounding::Significant(want) => want.max(1),
        SqliteFloatRounding::Fractional(precision) => {
            let position = i64::from(decimal_point)
                .saturating_add(i64::try_from(precision).unwrap_or(i64::MAX));
            if position == 0 && digits[0] >= b'5' {
                // A carry can create the first retained digit, e.g. %.0f of
                // 0.5 or %.2f of 0.005. Keep a leading zero to receive it.
                digits.insert(0, b'0');
                digit_count += 1;
                decimal_point += 1;
                1
            } else {
                usize::try_from(position).unwrap_or(0)
            }
        }
    };

    if round_at > 0 && (round_at < digit_count || digit_count > max_round_digits) {
        round_at = round_at.min(max_round_digits);
        if round_at == SQLITE_FLOAT_SIGNIFICANT_DIGITS {
            round_at = sqlite_adjust_17_digit_rounding(
                r,
                &digits,
                decimal_exponent,
                digit_count,
                decimal_point,
                round_at,
            );
        }
        if digits.get(round_at).copied().unwrap_or(b'0') >= b'5' {
            let mut idx = round_at - 1;
            loop {
                digits[idx] += 1;
                if digits[idx] <= b'9' {
                    break;
                }
                digits[idx] = b'0';
                if idx == 0 {
                    digits.insert(0, b'1');
                    round_at += 1;
                    decimal_point += 1;
                    break;
                }
                idx -= 1;
            }
        }
        digit_count = round_at;
        digits.truncate(digit_count);
    }

    while digit_count > 1 && digits[digit_count - 1] == b'0' {
        digit_count -= 1;
    }
    digits.truncate(digit_count);

    SqliteFloatDecode {
        digits,
        decimal_point,
        negative,
    }
}

fn sqlite_adjust_17_digit_rounding(
    r: f64,
    digits: &[u8],
    decimal_exponent: i32,
    digit_count: usize,
    decimal_point: i32,
    round_at: usize,
) -> usize {
    if digits.len() <= SQLITE_FLOAT_SIGNIFICANT_DIGITS {
        return round_at;
    }

    if digits[15] == b'9' && digits[14] == b'9' {
        let mut keep = 14usize;
        while keep > 0 && digits[keep - 1] == b'9' {
            keep -= 1;
        }
        let candidate = if keep == 0 {
            1
        } else {
            decimal_digits_to_u64(&digits[..keep]) + 1
        };
        if r == sqlite_fp10_convert2(
            candidate,
            decimal_exponent + digit_count as i32 - keep as i32,
        ) {
            return keep + 1;
        }
    } else if decimal_point >= digit_count as i32
        || (digits[15] == b'0' && digits[14] == b'0' && digits[13] == b'0')
    {
        let mut keep = 13usize;
        while keep > 0 && digits[keep - 1] == b'0' {
            keep -= 1;
        }
        if keep > 0 {
            let candidate = decimal_digits_to_u64(&digits[..keep]);
            if r == sqlite_fp10_convert2(
                candidate,
                decimal_exponent + digit_count as i32 - keep as i32,
            ) {
                return keep + 1;
            }
        }
    }

    round_at
}

fn decimal_digits_to_u64(digits: &[u8]) -> u64 {
    digits
        .iter()
        .fold(0_u64, |acc, digit| acc * 10 + u64::from(*digit - b'0'))
}

fn sqlite_fp2_convert10(mantissa: u64, binary_exponent: i32, digits: i32) -> (u64, i32) {
    let power = digits - 1 - pwr2_to_10(binary_exponent + 63);
    let (power_hi, power_lo) = power_of_ten(power);
    let (mut high, _) = sqlite_multiply_128(mantissa, power_hi);
    let _ = power_lo;
    if digits == 18 {
        high >>= -(binary_exponent + pwr10_to_2(power) + 2) as u32;
        (high.wrapping_add((high << 1) & 2) >> 1, -power)
    } else {
        high >>= -(binary_exponent + pwr10_to_2(power) + 1) as u32;
        (high, -power)
    }
}

fn sqlite_fp10_convert2(decimal: u64, power: i32) -> f64 {
    if power < SQLITE_POWERS_OF_TEN_FIRST {
        return 0.0;
    }
    if power > SQLITE_POWERS_OF_TEN_LAST {
        return f64::INFINITY;
    }

    let bit_width = 64 - decimal.leading_zeros() as i32;
    let binary_power = pwr10_to_2(power);
    let mut exponent = 53 - bit_width - binary_power;
    if exponent > 1074 {
        if exponent >= 1130 {
            return 0.0;
        }
        exponent = 1074;
    }

    let shift = -(exponent - (64 - bit_width) + binary_power + 3);
    let shift = shift.clamp(0, 63) as u32;
    let (mut power_hi, mut power_lo) = power_of_ten(power);
    if power_lo != 0 {
        power_hi = power_hi.wrapping_add(1);
        power_lo = !power_lo;
    }

    let shifted_decimal = decimal << (64 - bit_width);
    let (mut high, low) = sqlite_multiply_128(shifted_decimal, power_hi);
    let mid1 = (low >> 32) as u32;
    let mut sticky = 1_u64;
    if (high & low_mask(shift)) == 0 {
        let (mid2_high, _) = sqlite_multiply_128(shifted_decimal, u64::from(power_lo) << 32);
        let mid2 = (mid2_high >> 32) as u32;
        sticky = u64::from(mid1.wrapping_sub(mid2) > 1);
        high = high.wrapping_sub(u64::from(mid1 < mid2));
    }

    let mut rounded = (high >> shift) | sticky;
    let adjust = u32::from(rounded >= (1_u64 << 55) - 2);
    if adjust != 0 {
        rounded = (rounded >> adjust) | (rounded & 1);
        exponent -= adjust as i32;
    }

    let mut bits = (rounded + 1 + ((rounded >> 2) & 1)) >> 2;
    if exponent <= -972 {
        return f64::INFINITY;
    }
    if (bits & (1_u64 << 52)) != 0 {
        bits = (bits & !(1_u64 << 52)) | ((1075 - exponent) as u64) << 52;
    }
    f64::from_bits(bits)
}

fn low_mask(bits: u32) -> u64 {
    if bits == 0 { 0 } else { (1_u64 << bits) - 1 }
}

fn sqlite_multiply_128(left: u64, right: u64) -> (u64, u64) {
    let product = u128::from(left) * u128::from(right);
    ((product >> 64) as u64, product as u64)
}

fn sqlite_multiply_160(high: u64, low: u32, right: u64) -> (u64, u32) {
    let product =
        u128::from(high) * u128::from(right) + ((u128::from(low) * u128::from(right)) >> 32);
    (
        (product >> 64) as u64,
        ((product >> 32) & u128::from(u32::MAX)) as u32,
    )
}

fn pwr10_to_2(power: i32) -> i32 {
    (power * 108_853) >> 15
}

fn pwr2_to_10(power: i32) -> i32 {
    (power * 78_913) >> 18
}

fn power_of_ten(power: i32) -> (u64, u32) {
    const BASE: [u64; 27] = [
        0x8000_0000_0000_0000,
        0xa000_0000_0000_0000,
        0xc800_0000_0000_0000,
        0xfa00_0000_0000_0000,
        0x9c40_0000_0000_0000,
        0xc350_0000_0000_0000,
        0xf424_0000_0000_0000,
        0x9896_8000_0000_0000,
        0xbebc_2000_0000_0000,
        0xee6b_2800_0000_0000,
        0x9502_f900_0000_0000,
        0xba43_b740_0000_0000,
        0xe8d4_a510_0000_0000,
        0x9184_e72a_0000_0000,
        0xb5e6_20f4_8000_0000,
        0xe35f_a931_a000_0000,
        0x8e1b_c9bf_0400_0000,
        0xb1a2_bc2e_c500_0000,
        0xde0b_6b3a_7640_0000,
        0x8ac7_2304_89e8_0000,
        0xad78_ebc5_ac62_0000,
        0xd8d7_26b7_177a_8000,
        0x8786_7832_6eac_9000,
        0xa968_163f_0a57_b400,
        0xd3c2_1bce_cced_a100,
        0x8459_5161_4014_84a0,
        0xa56f_a5b9_9019_a5c8,
    ];
    const SCALE: [u64; 26] = [
        0x8049_a4ac_0c58_11ae,
        0xcf42_894a_5dce_35ea,
        0xa76c_5823_38ed_2621,
        0x873e_4f75_e222_4e68,
        0xda7f_5bf5_9096_6848,
        0xb080_392c_c434_9dec,
        0x8e93_8662_882a_f53e,
        0xe658_29b3_046b_0afa,
        0xba12_1a46_50e4_ddeb,
        0x964e_858c_91ba_2655,
        0xf2d5_6790_ab41_c2a2,
        0xc428_d05a_a475_1e4c,
        0x9e74_d1b7_91e0_7e48,
        0xcccc_cccc_cccc_cccc,
        0xcecb_8f27_f420_0f3a,
        0xa70c_3c40_a64e_6c51,
        0x86f0_ac99_b4e8_dafd,
        0xda01_ee64_1a70_8de9,
        0xb01a_e745_b101_e9e4,
        0x8e41_ade9_fbeb_c27d,
        0xe5d3_ef28_2a24_2e81,
        0xb9a7_4a06_37ce_2ee1,
        0x95f8_3d0a_1fb6_9cd9,
        0xf24a_01a7_3cf2_dccf,
        0xc3b8_3581_09e8_4f07,
        0x9e19_db92_b4e3_1ba9,
    ];
    const SCALE_LO: [u32; 26] = [
        0x205b_896d,
        0x5206_4cad,
        0xaf2a_f2b8,
        0x5a77_44a7,
        0xaf39_a475,
        0xbd8d_794e,
        0x547e_b47b,
        0x0cb4_a5a3,
        0x92f3_4d62,
        0x3a6a_07f9,
        0xfae2_7299,
        0xaa97_e14c,
        0x775e_a265,
        0xcccc_cccc,
        0x0000_0000,
        0x9990_90b6,
        0x69a0_28bb,
        0xe80e_6f48,
        0x5ec0_5dd0,
        0x1458_8f14,
        0x8f16_68c9,
        0x6d95_3e2c,
        0x4abd_af10,
        0xbc63_3b39,
        0x0a86_2f81,
        0x6c07_a2c2,
    ];

    debug_assert!((SQLITE_POWERS_OF_TEN_FIRST..=SQLITE_POWERS_OF_TEN_LAST).contains(&power));

    let (group, offset) = if power < 0 {
        if power == -1 {
            return (SCALE[13], SCALE_LO[13]);
        }
        let mut group = power / 27;
        let mut offset = power % 27;
        if offset != 0 {
            group -= 1;
            offset += 27;
        }
        (group, offset)
    } else if power < 27 {
        return (BASE[power as usize], 0);
    } else {
        (power / 27, power % 27)
    };

    let scale_idx = (group + 13) as usize;
    let mut high = SCALE[scale_idx];
    if offset == 0 {
        return (high, SCALE_LO[scale_idx]);
    }

    let (scaled, mut low) = sqlite_multiply_160(high, SCALE_LO[scale_idx], BASE[offset as usize]);
    high = scaled;
    if (high & (1_u64 << 63)) == 0 {
        high = (high << 1) | u64::from(low >> 31);
        low = (low << 1) | 1;
    }
    (high, low)
}

#[cfg(test)]
#[allow(clippy::float_cmp, clippy::approx_constant)]
mod tests {
    use super::*;

    struct ValuePoolTestGuard;

    impl ValuePoolTestGuard {
        fn new() -> Self {
            pool_clear();
            reset_value_pool_test_stats();
            Self
        }
    }

    impl Drop for ValuePoolTestGuard {
        fn drop(&mut self) {
            pool_clear();
            reset_value_pool_test_stats();
        }
    }

    /// bd-w4pr1.13.28 lever O1: the ASCII shortcut of `from_bytes_shared`
    /// gives what the validating path gives (`SmallText::new` of valid UTF-8,
    /// `HeapShared` past the inline capacity, byte-preserving Raw otherwise)
    /// for every length up to one past the inline capacity, over ASCII, NUL,
    /// one multi-byte character and one invalid byte at every position. A
    /// shortcut that checked only some of the bytes would turn the non-ASCII
    /// cases inline.
    #[test]
    fn record_text_ascii_shortcut_matches_validating_decode() {
        fn reference(bytes: &[u8]) -> (Vec<u8>, bool, bool) {
            match std::str::from_utf8(bytes) {
                Ok(text) => {
                    let inline = text.len() <= SMALL_TEXT_INLINE_CAP;
                    (text.as_bytes().to_vec(), true, inline)
                }
                Err(_) => (bytes.to_vec(), false, false),
            }
        }
        let mut cases: Vec<Vec<u8>> = Vec::new();
        for len in 0..=SMALL_TEXT_INLINE_CAP + 1 {
            let ascii: Vec<u8> = (0..len)
                .map(|i| b'a' + u8::try_from(i % 26).unwrap())
                .collect();
            cases.push(ascii.clone());
            for at in 0..len {
                let mut with_nul = ascii.clone();
                with_nul[at] = 0;
                cases.push(with_nul);
                let mut invalid = ascii.clone();
                invalid[at] = 0xFF;
                cases.push(invalid);
                let mut lone_continuation = ascii.clone();
                lone_continuation[at] = 0x80;
                cases.push(lone_continuation);
                if at + 1 < len {
                    let mut two_byte = ascii.clone();
                    two_byte[at] = 0xC3;
                    two_byte[at + 1] = 0xA9;
                    cases.push(two_byte);
                }
                if at + 1 == len {
                    let mut truncated = ascii.clone();
                    truncated[at] = 0xC3;
                    cases.push(truncated);
                }
            }
        }
        for bytes in &cases {
            let decoded = SmallText::from_record_text_bytes_shared(bytes, TextEncoding::Utf8);
            let (expected, valid, inline) = reference(bytes);
            assert_eq!(decoded.as_bytes_direct(), expected.as_slice(), "{bytes:?}");
            assert_eq!(decoded.is_valid_utf8(), valid, "{bytes:?}");
            assert_eq!(decoded.is_inline(), inline, "{bytes:?}");
            if valid {
                assert_eq!(decoded, SmallText::new(std::str::from_utf8(bytes).unwrap()));
            }
        }
    }

    fn log_value_pool_test_stats(test_name: &str) -> ValuePoolStats {
        let stats = value_pool_test_stats_snapshot();
        eprintln!(
            "bead_id=bd-nsvud test={test_name} slab_alloc_count={} slab_return_count={} global_alloc_fallback_count={} slab_high_water_mark={} pool_len={}",
            stats.slab_alloc_count,
            stats.slab_return_count,
            stats.global_alloc_fallback_count,
            stats.slab_high_water_mark,
            pool_len(),
        );
        stats
    }

    fn utf16_record_bytes(text: &str, little_endian: bool) -> Vec<u8> {
        text.encode_utf16()
            .flat_map(|unit| {
                if little_endian {
                    unit.to_le_bytes()
                } else {
                    unit.to_be_bytes()
                }
            })
            .collect()
    }

    #[test]
    fn from_record_text_bytes_utf8_passthrough() {
        assert_eq!(
            SmallText::from_record_text_bytes(b"table", TextEncoding::Utf8).as_str(),
            "table"
        );
        assert_eq!(
            SmallText::from_record_text_bytes(b"", TextEncoding::Utf8).as_str(),
            ""
        );
    }

    #[test]
    fn from_record_text_bytes_utf16_le_and_be_round_trip() {
        for text in ["table", "café", "日本語", "😀 grin", ""] {
            let le = SmallText::from_record_text_bytes(
                &utf16_record_bytes(text, true),
                TextEncoding::Utf16le,
            );
            assert_eq!(le.as_str(), text, "utf16le decode of {text:?}");
            let be = SmallText::from_record_text_bytes(
                &utf16_record_bytes(text, false),
                TextEncoding::Utf16be,
            );
            assert_eq!(be.as_str(), text, "utf16be decode of {text:?}");
        }
    }

    #[test]
    fn from_record_text_bytes_utf16_sqlite_master_ascii_case() {
        // The GoldGull mechanism (bd-bld9w): ASCII UTF-16LE "table" is byte-valid
        // UTF-8 with embedded NULs, so a naive UTF-8 decode yields t\0a\0b\0l\0e\0
        // and schema load silently drops the entry. Encoding-aware decode fixes it.
        let bytes = utf16_record_bytes("table", true);
        assert_eq!(bytes, vec![b't', 0, b'a', 0, b'b', 0, b'l', 0, b'e', 0]);
        assert_eq!(
            SmallText::from_record_text_bytes(&bytes, TextEncoding::Utf16le).as_str(),
            "table"
        );
        // A naive UTF-8 interpretation would NOT equal "table".
        assert_ne!(SmallText::from_bytes(&bytes).as_str(), "table");
    }

    #[test]
    fn malformed_utf16_keeps_native_units_and_separate_utf8_projection() {
        for decode in [
            SmallText::from_record_text_bytes,
            SmallText::from_record_text_bytes_shared,
        ] {
            let lone = decode(&[0, 0xd8], TextEncoding::Utf16le);
            assert_eq!(lone.as_str(), "\u{fffd}");
            assert_eq!(lone.as_bytes_direct(), &[0xed, 0xa0, 0x80]);
            assert!(lone.as_str_checked().is_none());
            assert_eq!(
                &*lone.to_record_text_bytes(TextEncoding::Utf16be),
                &[0xd8, 0]
            );
            assert_eq!(lone, decode(&[0xd8, 0], TextEncoding::Utf16be));
            // Both native sequences project to the same valid UTF-8 scalar.
            let malformed = decode(&[0xd8, 0, 0, 0x41], TextEncoding::Utf16be);
            let valid = SmallText::new("\u{10041}");
            assert_eq!(malformed.as_bytes_direct(), valid.as_bytes_direct());
            assert_ne!(malformed, valid);
            assert!(
                malformed
                    .cmp_binary_in(&valid, TextEncoding::Utf16be)
                    .is_lt()
            );
            assert_eq!(malformed, malformed.clone());
        }
    }

    #[test]
    fn utf16_decoded_text_compares_by_code_point_regardless_of_storage_encoding() {
        // bd-bld9w.4 COMPARE+COLLATE: TEXT comparison must operate on decoded
        // code points regardless of storage encoding, so `=` / `<` / ORDER BY
        // match sqlite3 on a UTF-16 database. from_record_text_bytes decodes
        // UTF-16LE/BE to a canonical UTF-8 SmallText, so Ord::cmp (via
        // as_str_checked) — which is also what BINARY collation reduces to on
        // valid UTF-8 — yields the same code-point ordering as the UTF-8 form.
        // Mixed ASCII/Latin-1/CJK/astral samples exercise 1..=4 UTF-8 byte
        // widths and cross the surrogate boundary.
        let samples = [
            "",
            "A",
            "Apple",
            "apple",
            "banana",
            "café",
            "cafz",
            "z",
            "Καλημέρα",
            "日本",
            "日本語",
            "😀",
            "😀grin",
        ];
        for a in samples {
            for b in samples {
                let expected = SmallText::new(a).cmp(&SmallText::new(b));
                for (enc, le) in [
                    (TextEncoding::Utf16le, true),
                    (TextEncoding::Utf16be, false),
                ] {
                    let da = SmallText::from_record_text_bytes(&utf16_record_bytes(a, le), enc);
                    let db = SmallText::from_record_text_bytes(&utf16_record_bytes(b, le), enc);
                    assert_eq!(
                        da.cmp(&db),
                        expected,
                        "bd-bld9w.4 {enc:?}: cmp({a:?}, {b:?}) must equal code-point order"
                    );
                    // A decoded UTF-16 value is byte-for-byte its UTF-8 twin, so
                    // it compares Equal to the value stored in a UTF-8 database.
                    assert_eq!(
                        da.cmp(&SmallText::new(a)),
                        std::cmp::Ordering::Equal,
                        "bd-bld9w.4 {enc:?}: decoded {a:?} must equal its UTF-8 form"
                    );
                }
            }
        }
    }

    #[test]
    fn binary_text_cmp_is_memcmp_of_the_stored_encoding() {
        // Stock BINARY on a UTF-16 database memcmps the stored UTF-16 bytes;
        // `binary_text_cmp` must reproduce that from the canonical UTF-8 form
        // without transcoding, for every pair and both byte orders.
        let samples = [
            "", "A", "a", "é", "Ā", "ÿ", "Đ", "名", "東", "杲", "\u{e000}", "\u{ffff}", "😀",
            "😀grin", "én12", "Ān15", "a\0", "ab",
        ];
        for a in samples {
            for b in samples {
                assert_eq!(
                    binary_text_cmp(a.as_bytes(), b.as_bytes(), TextEncoding::Utf8),
                    a.as_bytes().cmp(b.as_bytes()),
                    "UTF-8 is a plain memcmp: {a:?} vs {b:?}"
                );
                for (enc, le) in [
                    (TextEncoding::Utf16le, true),
                    (TextEncoding::Utf16be, false),
                ] {
                    let stored = utf16_record_bytes(a, le).cmp(&utf16_record_bytes(b, le));
                    assert_eq!(
                        binary_text_cmp(a.as_bytes(), b.as_bytes(), enc),
                        stored,
                        "{enc:?}: {a:?} vs {b:?} must order as the stored bytes"
                    );
                    assert_eq!(
                        SqliteValue::Text(SmallText::new(a))
                            .cmp_binary_in(&SqliteValue::Text(SmallText::new(b)), enc),
                        stored,
                        "{enc:?}: cmp_binary_in {a:?} vs {b:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn to_record_text_bytes_round_trips_from_record_text_bytes() {
        for text in ["", "table", "café", "日本語 mix", "😀 grin 🎉"] {
            for encoding in [
                TextEncoding::Utf8,
                TextEncoding::Utf16le,
                TextEncoding::Utf16be,
            ] {
                let value = SmallText::new(text);
                let encoded = value.to_record_text_bytes(encoding);
                let decoded = SmallText::from_record_text_bytes(&encoded, encoding);
                assert_eq!(
                    decoded.as_str(),
                    text,
                    "round-trip {text:?} via {encoding:?}"
                );
                assert_eq!(
                    value.record_text_byte_len(encoding),
                    encoded.len(),
                    "record_text_byte_len {text:?} via {encoding:?}"
                );
            }
        }
        // Raw invalid UTF-8 and RawUtf16 unpaired surrogate preserve exact lengths.
        let raw_utf8 = SmallText::from_bytes(&[0x61, 0xFF, 0x62]);
        assert_eq!(raw_utf8.record_text_byte_len(TextEncoding::Utf8), 3);
        let raw_utf16le =
            SmallText::from_record_text_bytes(&[0x00, 0xD8, 0x41, 0x00], TextEncoding::Utf16le);
        assert_eq!(raw_utf16le.record_text_byte_len(TextEncoding::Utf16le), 4);
        assert_eq!(raw_utf16le.record_text_byte_len(TextEncoding::Utf16be), 4);
        // UTF-8 encoding is zero-copy (borrows the value's exact bytes).
        let value = SmallText::new("borrow me");
        assert!(matches!(
            value.to_record_text_bytes(TextEncoding::Utf8),
            Cow::Borrowed(_)
        ));
        // UTF-16LE of ASCII "table" is the interleaved-NUL form.
        let table = SmallText::new("table");
        let le = table.to_record_text_bytes(TextEncoding::Utf16le);
        assert_eq!(&*le, &[b't', 0, b'a', 0, b'b', 0, b'l', 0, b'e', 0][..]);
    }

    #[test]
    fn test_slab_basic_alloc_dealloc() {
        let _guard = ValuePoolTestGuard::new();
        const ROUND_TRIP_COUNT: usize = 100;

        assert_eq!(pool_len(), 0);
        assert_eq!(pool_acquire(), None);
        assert_eq!(
            value_pool_test_stats_snapshot(),
            ValuePoolStats {
                slab_alloc_count: 0,
                slab_return_count: 0,
                global_alloc_fallback_count: 1,
                slab_high_water_mark: 0,
            }
        );

        reset_value_pool_test_stats();
        for value in 0..ROUND_TRIP_COUNT {
            pool_return(SqliteValue::Integer(value as i64));
        }
        assert_eq!(pool_len(), ROUND_TRIP_COUNT);
        assert_eq!(
            value_pool_test_stats_snapshot(),
            ValuePoolStats {
                slab_alloc_count: 0,
                slab_return_count: ROUND_TRIP_COUNT,
                global_alloc_fallback_count: 0,
                slab_high_water_mark: ROUND_TRIP_COUNT,
            }
        );

        reset_value_pool_test_stats();
        for expected in (0..ROUND_TRIP_COUNT).rev() {
            assert_eq!(pool_acquire(), Some(SqliteValue::Integer(expected as i64)));
        }
        assert_eq!(pool_len(), 0);
        assert_eq!(
            log_value_pool_test_stats("test_slab_basic_alloc_dealloc"),
            ValuePoolStats {
                slab_alloc_count: ROUND_TRIP_COUNT,
                slab_return_count: 0,
                global_alloc_fallback_count: 0,
                slab_high_water_mark: 0,
            }
        );
    }

    #[test]
    fn test_slab_exhaustion_fallback() {
        let _guard = ValuePoolTestGuard::new();

        for value in 0..=VALUE_POOL_CAP {
            pool_return(SqliteValue::Integer(value as i64));
        }
        assert_eq!(pool_len(), VALUE_POOL_CAP);
        assert_eq!(
            value_pool_test_stats_snapshot(),
            ValuePoolStats {
                slab_alloc_count: 0,
                slab_return_count: VALUE_POOL_CAP,
                global_alloc_fallback_count: 0,
                slab_high_water_mark: VALUE_POOL_CAP,
            }
        );

        reset_value_pool_test_stats();
        for _ in 0..VALUE_POOL_CAP {
            assert!(pool_acquire().is_some());
        }
        assert_eq!(pool_acquire(), None);
        assert_eq!(pool_len(), 0);
        assert_eq!(
            log_value_pool_test_stats("test_slab_exhaustion_fallback"),
            ValuePoolStats {
                slab_alloc_count: VALUE_POOL_CAP,
                slab_return_count: 0,
                global_alloc_fallback_count: 1,
                slab_high_water_mark: 0,
            }
        );
    }

    #[test]
    fn test_slab_no_leak() {
        let _guard = ValuePoolTestGuard::new();
        const ITERATIONS: usize = 10_000;

        let (weak_tx, weak_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();

        let worker = std::thread::spawn(move || {
            pool_clear();
            reset_value_pool_test_stats();

            let mut pooled_weak = None;
            let mut overflow_weak = None;
            for value in 0..ITERATIONS {
                let payload: Arc<[u8]> =
                    Arc::from(vec![(value % 251) as u8; 64].into_boxed_slice());
                if value == 0 {
                    pooled_weak = Some(Arc::downgrade(&payload));
                } else if value == ITERATIONS - 1 {
                    overflow_weak = Some(Arc::downgrade(&payload));
                }
                pool_return(SqliteValue::Blob(payload));
            }

            assert_eq!(
                pool_len(),
                VALUE_POOL_CAP,
                "the slab must retain at most VALUE_POOL_CAP entries",
            );
            weak_tx
                .send((
                    pooled_weak.expect("capture pooled weak handle"),
                    overflow_weak.expect("capture overflow weak handle"),
                    log_value_pool_test_stats("test_slab_no_leak"),
                ))
                .expect("send slab leak stats");
            release_rx.recv().expect("wait for release");
        });

        let (pooled_weak, overflow_weak, stats) =
            weak_rx.recv().expect("receive weak blob handles");
        assert!(
            pooled_weak.upgrade().is_some(),
            "pooled blob should remain alive while the owning thread is running"
        );
        assert!(
            overflow_weak.upgrade().is_none(),
            "values beyond VALUE_POOL_CAP should fall back to normal drop instead of staying pooled"
        );
        assert_eq!(
            stats,
            ValuePoolStats {
                slab_alloc_count: 0,
                slab_return_count: VALUE_POOL_CAP,
                global_alloc_fallback_count: 0,
                slab_high_water_mark: VALUE_POOL_CAP,
            }
        );

        release_tx.send(()).expect("release worker thread");
        worker.join().expect("join worker");

        assert!(
            pooled_weak.upgrade().is_none(),
            "thread-local slab contents must be dropped when the thread exits"
        );
    }

    #[test]
    fn test_slab_thread_local_isolation() {
        let _guard = ValuePoolTestGuard::new();

        pool_return(SqliteValue::Integer(11));
        assert_eq!(pool_len(), 1);

        let worker = std::thread::spawn(|| {
            pool_clear();
            reset_value_pool_test_stats();

            assert_eq!(pool_len(), 0, "worker thread must start with an empty slab");
            pool_return(SqliteValue::Integer(22));
            assert_eq!(pool_len(), 1);
            assert_eq!(
                value_pool_test_stats_snapshot(),
                ValuePoolStats {
                    slab_alloc_count: 0,
                    slab_return_count: 1,
                    global_alloc_fallback_count: 0,
                    slab_high_water_mark: 1,
                }
            );
            assert_eq!(pool_acquire(), Some(SqliteValue::Integer(22)));
            assert_eq!(pool_len(), 0);
        });
        worker.join().expect("join worker");

        assert_eq!(
            pool_len(),
            1,
            "worker thread slab operations must not affect the caller thread"
        );
        assert_eq!(pool_acquire(), Some(SqliteValue::Integer(11)));
        assert_eq!(pool_len(), 0);
        let stats = log_value_pool_test_stats("test_slab_thread_local_isolation");
        assert_eq!(
            stats,
            ValuePoolStats {
                slab_alloc_count: 1,
                slab_return_count: 1,
                global_alloc_fallback_count: 0,
                slab_high_water_mark: 1,
            }
        );
    }

    #[test]
    fn test_slab_zero_malloc_steady_state() {
        let _guard = ValuePoolTestGuard::new();
        const WARM_POOL_DEPTH: usize = VALUE_POOL_CAP;
        const ITERATIONS: usize = 1_000;
        const INITIAL_TEXT: &str =
            "steady-state pooled string backing store for bd-nsvud warmup payload";
        const REUSED_TEXT: &str = "steady-state pooled overwrite stays in-buffer";

        assert!(
            REUSED_TEXT.len() <= INITIAL_TEXT.len(),
            "steady-state overwrite must fit within the warmed heap allocation"
        );

        for _ in 0..WARM_POOL_DEPTH {
            pool_return(SqliteValue::Text(SmallText::new(INITIAL_TEXT)));
        }
        assert_eq!(pool_len(), WARM_POOL_DEPTH);

        reset_value_pool_test_stats();
        for _ in 0..ITERATIONS {
            let mut reused = pool_acquire().unwrap_or(SqliteValue::Null);
            let SqliteValue::Text(existing) = &mut reused else {
                panic!("warmed slab entry should remain a text value");
            };
            let original_ptr = existing.as_str().as_ptr();
            existing.overwrite(REUSED_TEXT);
            assert_eq!(
                existing.as_str().as_ptr(),
                original_ptr,
                "steady-state overwrite should reuse the warmed heap buffer",
            );
            assert_eq!(existing.as_str(), REUSED_TEXT);
            pool_return(reused);
        }

        assert_eq!(pool_len(), WARM_POOL_DEPTH);
        assert_eq!(
            log_value_pool_test_stats("test_slab_zero_malloc_steady_state"),
            ValuePoolStats {
                slab_alloc_count: ITERATIONS,
                slab_return_count: ITERATIONS,
                global_alloc_fallback_count: 0,
                slab_high_water_mark: WARM_POOL_DEPTH,
            }
        );
    }

    #[test]
    fn test_small_text_heap_clone_lazily_promotes_to_shared_arc() {
        let text = SmallText::new("this string is definitely longer than twenty three bytes");
        let SmallTextRepr::HeapOwned { shared, .. } = &text.repr else {
            panic!("long text should start in heap-owned mode");
        };
        assert!(
            shared.get().is_none(),
            "long text should not allocate Arc eagerly before cloning"
        );

        let cloned = text.clone();

        let SmallTextRepr::HeapOwned { shared, .. } = &text.repr else {
            panic!("original text should remain heap-owned after clone");
        };
        assert!(
            shared.get().is_some(),
            "first clone should materialize a shared Arc lazily"
        );
        assert!(
            matches!(cloned.repr, SmallTextRepr::HeapShared(_)),
            "cloned text should use the shared Arc representation"
        );
        assert_eq!(text.as_str(), cloned.as_str());
    }

    #[test]
    fn test_small_text_invalid_utf8_clone_compare_and_serde_fail_closed() {
        let bytes: &[u8] = &[0x80, 0xC0, 0xAF];
        let text = SmallText::from_bytes(bytes);
        assert!(!text.is_valid_utf8());
        assert_eq!(text.as_str_checked(), None);
        assert_eq!(text.as_bytes_direct(), bytes);
        assert_eq!(text.len(), bytes.len());
        assert!(!text.is_inline());

        let cloned = text.clone();
        assert_eq!(cloned, text);
        assert_eq!(cloned.as_bytes_direct(), bytes);
        assert_ne!(
            text,
            SmallText::new("\u{FFFD}\u{FFFD}\u{FFFD}"),
            "lossy display text must not define SQLite TEXT equality"
        );

        let error = serde_json::to_string(&text)
            .expect_err("raw TEXT must not be silently substituted during string serialization");
        assert!(
            error.to_string().contains("invalid UTF-8"),
            "serialization failure must explain the unsupported Rust-string boundary: {error}"
        );
    }

    #[test]
    fn test_sql_concat_blob_operands_keep_exact_bytes() {
        let blob = |b: &[u8]| SqliteValue::Blob(b.to_vec().into());
        let joined = blob(&[0x00, 0xFF])
            .sql_concat(&blob(&[0xAA]), TextEncoding::Utf8)
            .unwrap();
        let SqliteValue::Text(text) = &joined else {
            panic!("blob || blob must be TEXT, got {joined:?}");
        };
        // The lossy path produced 00 EF BF BD EF BF BD; SQLite keeps 00 FF AA.
        assert_eq!(text.as_bytes_direct(), &[0x00, 0xFF, 0xAA]);
        assert!(!text.is_valid_utf8());

        let mixed = blob(&[0xC0, 0xFF, 0xEE])
            .sql_concat(&SqliteValue::Text("x".into()), TextEncoding::Utf8)
            .unwrap();
        let SqliteValue::Text(text) = &mixed else {
            panic!("blob || text must be TEXT");
        };
        assert_eq!(text.as_bytes_direct(), &[0xC0, 0xFF, 0xEE, b'x']);

        // Valid UTF-8 blob bytes become ordinary text.
        let ascii = blob(b"ab")
            .sql_concat(&SqliteValue::Integer(7), TextEncoding::Utf8)
            .unwrap();
        assert_eq!(ascii, SqliteValue::Text("ab7".into()));
    }

    #[test]
    fn test_sql_concat_joins_native_bytes_in_utf16() {
        let blob = |b: &[u8]| SqliteValue::Blob(b.to_vec().into());
        let text = |s: &str| SqliteValue::Text(s.into());
        // Little-endian units; the other byte order swaps each pair of them.
        let cases: [(SqliteValue, SqliteValue, &[u16]); 8] = [
            (text("é"), text("b"), &[0xE9, 0x62]),
            (text("a"), SqliteValue::Integer(7), &[0x61, 0x37]),
            (blob(&[0x61, 0]), text("b"), &[0x61, 0x62]),
            (SqliteValue::Integer(7), blob(&[0x61, 0]), &[0x37, 0x61]),
            // An unpaired surrogate does not take the next unit with it...
            (blob(&[0, 0xD8]), text("b"), &[0xD800, 0x62]),
            (
                blob(&[0, 0xDC]),
                SqliteValue::Float(2.5),
                &[0xDC00, 0x32, 0x2E, 0x35],
            ),
            // ...unless that is its other half.
            (blob(&[0, 0xD8]), blob(&[0, 0xDC]), &[0xD800, 0xDC00]),
            (blob(&[]), text("b"), &[0x62]),
        ];
        for (left, right, units) in cases {
            for encoding in [TextEncoding::Utf16le, TextEncoding::Utf16be] {
                let bytes = |unit: &u16| match encoding {
                    TextEncoding::Utf16be => unit.to_be_bytes(),
                    _ => unit.to_le_bytes(),
                };
                // The BLOBs above are little-endian text.
                let native = |value: &SqliteValue| match value {
                    SqliteValue::Blob(blob) if encoding == TextEncoding::Utf16be => {
                        let (pairs, _) = blob.as_chunks::<2>();
                        SqliteValue::Blob(pairs.iter().flat_map(|&[a, b]| [b, a]).collect())
                    }
                    other => other.clone(),
                };
                let (left, right) = (native(&left), native(&right));
                let joined = left.sql_concat(&right, encoding).unwrap();
                let SqliteValue::Text(joined) = &joined else {
                    panic!("{left:?} || {right:?} must be TEXT, got {joined:?}");
                };
                let expected: Vec<u8> = units.iter().flat_map(bytes).collect();
                assert_eq!(
                    joined.to_record_text_bytes(encoding).as_ref(),
                    expected.as_slice(),
                    "{left:?} || {right:?} in {encoding:?}"
                );
            }
        }
        // An odd last byte is no character of its own: 61 | 63 00.
        let odd = blob(&[0x61]).sql_concat(&text("c"), TextEncoding::Utf16le);
        assert_eq!(odd.unwrap(), text("\u{6361}"));
    }

    #[test]
    fn test_sql_concat_refuses_a_result_past_max_length_before_building_it() {
        // One shared 500_000_001-byte operand: `half || half` would be
        // 1_000_000_002 bytes, past MAX_LENGTH, and is refused (no 1 GB
        // result is allocated). The boundary itself (exactly MAX_LENGTH
        // succeeds) is pinned against stock in fsqlite-core's
        // bd_0f4rg_length_limit_oracle.
        let half = SqliteValue::Blob(Arc::from(vec![0_u8; 500_000_001]));
        assert!(matches!(
            half.sql_concat(&half, TextEncoding::Utf8),
            Err(fsqlite_error::FrankenError::TooBig)
        ));
        // NULL wins before the length test, as in OP_Concat.
        assert_eq!(
            half.sql_concat(&SqliteValue::Null, TextEncoding::Utf8)
                .unwrap(),
            SqliteValue::Null
        );
        assert_eq!(
            SqliteValue::Null
                .sql_concat(&half, TextEncoding::Utf8)
                .unwrap(),
            SqliteValue::Null
        );
    }

    #[test]
    fn test_sql_concat_text_numbers_and_null() {
        let t = |s: &str| SqliteValue::Text(s.into());
        let concat = |left: &SqliteValue, right: &SqliteValue| {
            left.sql_concat(right, TextEncoding::Utf8).unwrap()
        };
        assert_eq!(concat(&t("a"), &t("b")), t("ab"));
        assert_eq!(
            concat(&SqliteValue::Integer(1), &SqliteValue::Float(2.5)),
            t("12.5")
        );
        assert_eq!(concat(&t("x"), &SqliteValue::Null), SqliteValue::Null);
        assert_eq!(concat(&SqliteValue::Null, &t("x")), SqliteValue::Null);
        assert_eq!(concat(&t(""), &t("")), t(""));

        // Invalid UTF-8 TEXT stays byte-exact through concatenation.
        let raw = SqliteValue::Text(SmallText::from_bytes(&[0x80, 0x81]));
        let SqliteValue::Text(out) = concat(&raw, &t("z")) else {
            panic!("text || text must be TEXT");
        };
        assert_eq!(out.as_bytes_direct(), &[0x80, 0x81, b'z']);
    }

    #[test]
    fn test_write_i64_decimal_matches_to_string() {
        let mut values = vec![
            0,
            1,
            -1,
            9,
            -9,
            10,
            -10,
            99,
            100,
            i64::MAX,
            i64::MIN,
            i64::MAX - 1,
            i64::MIN + 1,
        ];
        let mut power = 1_i64;
        while let Some(next) = power.checked_mul(10) {
            values.extend([power - 1, power, power + 1, -power + 1, -power, -power - 1]);
            power = next;
        }
        values.extend((-2_000..2_000).map(|i| i * 7_919));
        for value in values {
            let mut digits = [0_u8; I64_DECIMAL_MAX_LEN];
            assert_eq!(
                write_i64_decimal(value, &mut digits),
                value.to_string().as_bytes(),
                "decimal digits of {value}"
            );
        }
    }

    #[test]
    fn test_sql_concat_inline_path_matches_rendered_bytes() {
        let t = |s: &str| SqliteValue::Text(s.into());
        let operands = vec![
            t(""),
            t("row-"),
            t("üé€"),
            t("abcdefghijklmnopqrstu"),
            t("abcdefghijklmnopqrstuv"),
            t("abcdefghijklmnopqrstuvw"),
            t("abcdefghijklmnopqrstuvwx"),
            SqliteValue::Text(SmallText::from_bytes(&[0x80, b'q'])),
            SqliteValue::Integer(0),
            SqliteValue::Integer(7),
            SqliteValue::Integer(-7),
            SqliteValue::Integer(12),
            SqliteValue::Integer(i64::MAX),
            SqliteValue::Integer(i64::MIN),
            SqliteValue::Float(1.5),
            SqliteValue::Float(-0.25),
            SqliteValue::Blob(vec![0x61, 0x62].into()),
            SqliteValue::Blob(vec![0x00, 0xFF].into()),
            SqliteValue::Null,
        ];
        // The bytes SQLite's `||` produces, built without sql_concat.
        let rendered = |v: &SqliteValue| -> Vec<u8> {
            match v {
                SqliteValue::Integer(i) => i.to_string().into_bytes(),
                SqliteValue::Float(f) => format_sqlite_float(*f).into_bytes(),
                SqliteValue::Text(s) => s.as_bytes_direct().to_vec(),
                SqliteValue::Blob(b) => b.to_vec(),
                SqliteValue::Null => Vec::new(),
            }
        };
        for left in &operands {
            for right in &operands {
                let joined = left.sql_concat(right, TextEncoding::Utf8).unwrap();
                if left.is_null() || right.is_null() {
                    assert_eq!(joined, SqliteValue::Null, "{left:?} || {right:?}");
                    continue;
                }
                let SqliteValue::Text(text) = &joined else {
                    panic!("{left:?} || {right:?} must be TEXT, got {joined:?}");
                };
                let mut expected = rendered(left);
                expected.extend(rendered(right));
                assert_eq!(
                    text.as_bytes_direct(),
                    expected.as_slice(),
                    "{left:?} || {right:?}"
                );
                let valid = std::str::from_utf8(&expected).is_ok();
                assert_eq!(text.is_valid_utf8(), valid, "{left:?} || {right:?}");
                if valid {
                    assert_eq!(
                        text.is_inline(),
                        expected.len() <= SmallText::INLINE_CAPACITY,
                        "{left:?} || {right:?} storage"
                    );
                    assert_eq!(text.as_str().as_bytes(), expected.as_slice());
                }
            }
        }
    }

    #[test]
    fn test_text_bytes_never_substitutes_replacement_characters() {
        assert_eq!(
            SqliteValue::Blob(vec![0xFF].into()).text_bytes().as_ref(),
            &[0xFF]
        );
        assert_eq!(SqliteValue::Integer(-3).text_bytes().as_ref(), b"-3");
        assert!(SqliteValue::Null.text_bytes().is_empty());
    }

    #[test]
    fn test_small_text_overwrite_reuses_unique_heap_buffer() {
        let mut text = SmallText::new("this string is definitely longer than twenty three bytes");
        let (original_ptr, original_capacity) = match &text.repr {
            SmallTextRepr::HeapOwned { text, shared } => {
                assert!(shared.get().is_none(), "fresh heap text should be unshared");
                (text.as_ptr(), text.capacity())
            }
            _ => panic!("long text should start in heap-owned mode"),
        };

        text.overwrite("another long string that still fits the same allocation");

        match &text.repr {
            SmallTextRepr::HeapOwned { text, shared } => {
                assert!(
                    shared.get().is_none(),
                    "overwrite should keep text single-owner"
                );
                assert_eq!(text.as_ptr(), original_ptr);
                assert_eq!(text.capacity(), original_capacity);
                assert_eq!(
                    text.as_str(),
                    "another long string that still fits the same allocation"
                );
            }
            _ => panic!("overwrite should keep long text in heap-owned mode"),
        }
    }

    #[test]
    fn test_small_text_overwrite_detaches_from_shared_arc() {
        let original = "this string is definitely longer than twenty three bytes";
        let mut text = SmallText::new(original);
        let (original_ptr, original_capacity) = match &text.repr {
            SmallTextRepr::HeapOwned { text, .. } => (text.as_ptr(), text.capacity()),
            _ => panic!("long text should start in heap-owned mode"),
        };
        let replacement = "replacement text that must not mutate the shared clone";
        assert!(
            replacement.len() <= original_capacity,
            "replacement should fit the original heap allocation for this regression",
        );
        let clone = text.clone();

        text.overwrite(replacement);

        assert_eq!(
            clone.as_str(),
            original,
            "existing shared clones must keep the original contents"
        );
        assert_eq!(text.as_str(), replacement);
        match &text.repr {
            SmallTextRepr::HeapOwned { text, shared } => {
                assert_eq!(
                    text.as_ptr(),
                    original_ptr,
                    "overwriting a cloned long string should keep the owned buffer",
                );
                assert_eq!(
                    text.capacity(),
                    original_capacity,
                    "detaching from the shared cache should preserve capacity",
                );
                assert!(
                    shared.get().is_none(),
                    "overwrite should reset the lazy shared cache after detaching"
                );
            }
            _ => panic!("overwrite should restore heap-owned mode"),
        }
    }

    #[test]
    fn test_pool_return_reusable_keeps_only_reusable_heap_storage() {
        let _guard = ValuePoolTestGuard::new();

        pool_return_reusable(SqliteValue::Text(SmallText::new("tiny")));
        assert_eq!(
            pool_len(),
            0,
            "inline text should not occupy reusable slab slots",
        );

        let owned_text = SmallText::new("this string is definitely longer than twenty three bytes");
        let _clone = owned_text.clone();
        pool_return_reusable(SqliteValue::Text(owned_text));
        assert_eq!(
            pool_len(),
            1,
            "heap-owned text should stay reusable even after serving shared clones",
        );
        assert!(matches!(pool_acquire(), Some(SqliteValue::Text(_))));
        assert_eq!(pool_len(), 0);

        let shared_text =
            Arc::<str>::from("this string is definitely longer than twenty three bytes");
        pool_return_reusable(SqliteValue::Text(SmallText::from_arc(Arc::clone(
            &shared_text,
        ))));
        assert_eq!(
            pool_len(),
            0,
            "arc-backed shared text should not enter the reusable slab",
        );

        let shared_blob = Arc::<[u8]>::from([0xCA_u8, 0xFE, 0xBA, 0xBE].as_slice());
        pool_return_reusable(SqliteValue::Blob(Arc::clone(&shared_blob)));
        assert_eq!(
            pool_len(),
            0,
            "shared blob allocations should not displace reusable slab entries",
        );

        let unique_blob = Arc::<[u8]>::from([1_u8, 2, 3, 4].as_slice());
        pool_return_reusable(SqliteValue::Blob(unique_blob));
        assert_eq!(
            pool_len(),
            1,
            "unique blob allocations should remain eligible for slab reuse",
        );
    }

    #[test]
    fn test_small_text_concurrent_clone_promotion_keeps_contents_stable() {
        let text = Arc::new(SmallText::new(
            "this string is definitely longer than twenty three bytes",
        ));
        let expected = text.as_str().to_owned();
        let SmallTextRepr::HeapOwned { shared, .. } = &text.repr else {
            panic!("long text should start in heap-owned mode");
        };
        assert!(
            shared.get().is_none(),
            "shared Arc should still be lazy before concurrent clones"
        );

        let barrier = Arc::new(std::sync::Barrier::new(5));
        let mut workers = Vec::new();
        for _ in 0..4 {
            let text = Arc::clone(&text);
            let barrier = Arc::clone(&barrier);
            let expected = expected.clone();
            workers.push(std::thread::spawn(move || {
                barrier.wait();
                for _ in 0..64 {
                    let cloned = (*text).clone();
                    assert_eq!(cloned.as_str(), expected);
                    assert!(
                        matches!(cloned.repr, SmallTextRepr::HeapShared(_)),
                        "concurrent clone should reuse the shared Arc representation"
                    );
                }
            }));
        }

        barrier.wait();
        for worker in workers {
            worker
                .join()
                .expect("join concurrent small-text clone worker");
        }

        let SmallTextRepr::HeapOwned { shared, .. } = &text.repr else {
            panic!("original text should remain heap-owned after clone promotion");
        };
        let shared = shared
            .get()
            .expect("concurrent clones should promote the lazy shared Arc");
        assert_eq!(shared.as_ref(), expected);
        assert_eq!(text.as_str(), expected);
    }

    #[test]
    fn null_properties() {
        let v = SqliteValue::Null;
        assert!(v.is_null());
        assert_eq!(v.to_integer(), 0);
        assert_eq!(v.to_float(), 0.0);
        assert_eq!(v.to_text(), "");
        assert_eq!(v.to_string(), "NULL");
    }

    #[test]
    fn integer_properties() {
        let v = SqliteValue::Integer(42);
        assert!(!v.is_null());
        assert_eq!(v.as_integer(), Some(42));
        assert_eq!(v.to_integer(), 42);
        assert_eq!(v.to_float(), 42.0);
        assert_eq!(v.to_text(), "42");
    }

    #[test]
    fn exact_integer_keys_include_minimum_but_column_affinity_does_not() {
        let low = SqliteValue::Float(-9_223_372_036_854_775_808.0);
        assert_eq!(low.to_exact_integer(), Some(i64::MIN));
        assert_eq!(low.to_required_integer(), Some(i64::MIN));
        assert_eq!(
            SqliteValue::Text("-9223372036854775808".into()).to_required_integer(),
            Some(i64::MIN)
        );
        assert_eq!(
            SqliteValue::Text("-9223372036854775808.0".into()).to_required_integer(),
            None
        );
        assert_eq!(
            SqliteValue::Text("3e1".into()).to_required_integer(),
            Some(30)
        );
        assert_eq!(low.clone().apply_affinity(TypeAffinity::Integer), low);
        assert_eq!(
            SqliteValue::Text(" -9223372036854775808.0 ".into()).to_exact_integer(),
            Some(i64::MIN)
        );
        assert_eq!(
            SqliteValue::Integer(i64::MAX).to_exact_integer(),
            Some(i64::MAX)
        );
        assert_eq!(SqliteValue::Float(-0.0).to_exact_integer(), Some(0));
        assert_eq!(SqliteValue::Text("3e1".into()).to_exact_integer(), Some(30));
        for value in [
            SqliteValue::Float(-9_223_372_036_854_777_856.0),
            SqliteValue::Float(9_223_372_036_854_775_808.0),
            SqliteValue::Float(2.5),
            SqliteValue::Float(f64::INFINITY),
            SqliteValue::Float(f64::NAN),
            SqliteValue::Text("1x".into()),
            SqliteValue::Text("".into()),
            SqliteValue::Blob(vec![b'1'].into()),
            SqliteValue::Null,
        ] {
            assert_eq!(value.to_exact_integer(), None, "{value:?}");
            assert_eq!(value.to_required_integer(), None, "{value:?}");
        }
    }

    #[test]
    fn float_properties() {
        let v = SqliteValue::Float(3.14);
        assert_eq!(v.as_float(), Some(3.14));
        assert_eq!(v.to_integer(), 3);
        assert_eq!(v.to_text(), "3.14");
    }

    #[test]
    fn text_properties() {
        let v = SqliteValue::Text(SmallText::new("hello"));
        assert_eq!(v.as_text(), Some("hello"));
        assert_eq!(v.to_integer(), 0);
        assert_eq!(v.to_float(), 0.0);
    }

    #[test]
    fn text_numeric_coercion() {
        let v = SqliteValue::Text(SmallText::new("123"));
        assert_eq!(v.to_integer(), 123);
        assert_eq!(v.to_float(), 123.0);

        let v = SqliteValue::Text(SmallText::new("3.14"));
        assert_eq!(v.to_integer(), 3);
        assert_eq!(v.to_float(), 3.14);
    }

    #[test]
    fn text_numeric_coercion_ignores_hex_text_prefixes() {
        let v = SqliteValue::Text(SmallText::new("0x10"));
        assert_eq!(v.to_integer(), 0);
        assert_eq!(v.to_float(), 0.0);

        let v = SqliteValue::Blob(Arc::from(b"0x10".as_slice()));
        assert_eq!(v.to_integer(), 0);
        assert_eq!(v.to_float(), 0.0);
    }

    #[test]
    fn sum_numeric_value_preserves_sqlite_integer_text_boundary() {
        assert_eq!(
            SqliteValue::Text(SmallText::new(" +123 ")).to_sum_numeric_value(),
            SqliteValue::Integer(123)
        );
        assert_eq!(
            SqliteValue::Text(SmallText::new("\u{00a0}123")).to_sum_numeric_value(),
            SqliteValue::Float(0.0)
        );
        assert_eq!(
            SqliteValue::Text(SmallText::new("123\u{00a0}")).to_sum_numeric_value(),
            SqliteValue::Float(123.0)
        );
        assert_eq!(
            SqliteValue::Text(SmallText::new("1.0")).to_sum_numeric_value(),
            SqliteValue::Float(1.0)
        );
        assert_eq!(
            SqliteValue::Text(SmallText::new("123abc")).to_sum_numeric_value(),
            SqliteValue::Float(123.0)
        );
        assert_eq!(
            SqliteValue::Text(SmallText::new("")).to_sum_numeric_value(),
            SqliteValue::Float(0.0)
        );
        assert_eq!(
            SqliteValue::Blob(Arc::from(b"123".as_slice())).to_sum_numeric_value(),
            SqliteValue::Float(123.0)
        );
    }

    #[test]
    fn test_integer_numeric_type_uses_sqlite_prefix_rules() {
        assert!(SqliteValue::Text(SmallText::new("123abc")).is_integer_numeric_type());
        assert!(SqliteValue::Blob(Arc::from(b"123a".as_slice())).is_integer_numeric_type());
        assert!(!SqliteValue::Text(SmallText::new("1.5e2abc")).is_integer_numeric_type());
        assert!(!SqliteValue::Text(SmallText::new("abc")).is_integer_numeric_type());
    }

    #[test]
    fn sql_div_and_sql_rem_take_arithmetic_operand_types() {
        // `SqliteValue` equality is numeric (INTEGER 0 == REAL 0.0), so the
        // storage class is checked through the derived `Debug` text.
        fn class(v: &SqliteValue) -> String {
            format!("{v:?}")
        }
        let text = |s: &str| SqliteValue::Text(SmallText::new(s));
        let int = SqliteValue::Integer;
        let cases = [
            // bd-5lrpw: text with no numeric prefix is INTEGER 0, not REAL 0.0.
            (text("x").sql_div(&int(3)), "Integer(0)"),
            (text("x").sql_rem(&int(3)), "Integer(0)"),
            (
                SqliteValue::Blob(Arc::from(b"A".as_slice())).sql_rem(&int(3)),
                "Integer(0)",
            ),
            (text("").sql_div(&text("2")), "Integer(0)"),
            // Numeric text divides as an integer.
            (text("17").sql_div(&int(5)), "Integer(3)"),
            (text("12abc").sql_rem(&int(5)), "Integer(2)"),
            // A REAL-looking or out-of-range prefix stays REAL, even for `%`.
            (text("2.5").sql_rem(&int(2)), "Float(0.0)"),
            (
                text("9223372036854775808").sql_div(&int(2)),
                "Float(4.611686018427388e18)",
            ),
            // Overflow promotes; zero divisors, NULL and NaN give NULL.
            (
                int(i64::MIN).sql_div(&int(-1)),
                "Float(9.223372036854776e18)",
            ),
            (int(i64::MIN).sql_rem(&int(-1)), "Integer(0)"),
            (int(5).sql_div(&int(0)), "Null"),
            (int(5).sql_rem(&text("x")), "Null"),
            (
                SqliteValue::Float(1.0).sql_div(&SqliteValue::Float(0.0)),
                "Null",
            ),
            (SqliteValue::Null.sql_div(&int(1)), "Null"),
            (
                SqliteValue::Float(f64::INFINITY).sql_div(&SqliteValue::Float(f64::INFINITY)),
                "Null",
            ),
        ];
        for (index, (value, expected)) in cases.iter().enumerate() {
            assert_eq!(class(value), *expected, "case {index}");
        }
    }

    #[test]
    fn test_sqlite_value_integer_real_comparison_equal() {
        let int_value = SqliteValue::Integer(3);
        let real_value = SqliteValue::Float(3.0);
        assert_eq!(int_value.partial_cmp(&real_value), Some(Ordering::Equal));
        assert_eq!(real_value.partial_cmp(&int_value), Some(Ordering::Equal));
    }

    #[test]
    fn test_sqlite_value_text_to_integer_coercion() {
        let text_value = SqliteValue::Text(SmallText::new("123"));
        let coerced = text_value.apply_affinity(TypeAffinity::Integer);
        assert_eq!(coerced, SqliteValue::Integer(123));
    }

    #[test]
    fn blob_properties() {
        let v = SqliteValue::Blob(Arc::from([0xDE, 0xAD].as_slice()));
        assert_eq!(v.as_blob(), Some(&[0xDE, 0xAD][..]));
        assert_eq!(v.to_integer(), 0);
        assert_eq!(v.to_float(), 0.0);
        // to_text() interprets blob bytes as UTF-8 (matching CAST(blob AS TEXT)).
        // 0xDE 0xAD is valid UTF-8 encoding of U+07AD.
        assert_eq!(v.to_text(), "\u{07AD}");
    }

    #[test]
    fn display_formatting() {
        assert_eq!(SqliteValue::Null.to_string(), "NULL");
        assert_eq!(SqliteValue::Integer(42).to_string(), "42");
        assert_eq!(SqliteValue::Integer(-1).to_string(), "-1");
        assert_eq!(SqliteValue::Float(1.5).to_string(), "1.5");
        assert_eq!(SqliteValue::Text(SmallText::new("hi")).to_string(), "'hi'");
        assert_eq!(
            SqliteValue::Blob(Arc::from([0xCA, 0xFE].as_slice())).to_string(),
            "X'CAFE'"
        );
    }

    #[test]
    fn sort_order_null_first() {
        let null = SqliteValue::Null;
        let int = SqliteValue::Integer(0);
        let text = SqliteValue::Text(SmallText::new(""));
        let blob = SqliteValue::Blob(Arc::from(&[] as &[u8]));

        assert!(null < int);
        assert!(int < text);
        assert!(text < blob);
    }

    #[test]
    fn sort_order_integers() {
        let a = SqliteValue::Integer(1);
        let b = SqliteValue::Integer(2);
        assert!(a < b);
        assert_eq!(a.partial_cmp(&a), Some(Ordering::Equal));
    }

    #[test]
    fn sort_order_mixed_numeric() {
        let int = SqliteValue::Integer(1);
        let float = SqliteValue::Float(1.5);
        assert!(int < float);

        let int = SqliteValue::Integer(2);
        assert!(int > float);
    }

    #[test]
    fn test_int_float_precision_at_i64_boundary() {
        // i64::MAX cast to f64 rounds UP to 9223372036854775808.0.
        // The naive (i as f64) comparison would say Equal, but C SQLite
        // correctly reports i64::MAX < 9223372036854775808.0.
        let imax = SqliteValue::Integer(i64::MAX);
        let fmax = SqliteValue::Float(9_223_372_036_854_775_808.0);
        assert_eq!(
            imax.partial_cmp(&fmax),
            Some(Ordering::Less),
            "i64::MAX must be Less than 9223372036854775808.0"
        );

        // Two distinct large integers that map to the same f64.
        let a = SqliteValue::Integer(i64::MAX);
        let b = SqliteValue::Integer(i64::MAX - 1);
        let f = SqliteValue::Float(i64::MAX as f64);
        // a > b, but both should compare consistently vs the float.
        assert_eq!(a.partial_cmp(&b), Some(Ordering::Greater));
        // Both are less than the rounded-up float.
        assert_eq!(a.partial_cmp(&f), Some(Ordering::Less));
        assert_eq!(b.partial_cmp(&f), Some(Ordering::Less));
    }

    #[test]
    fn test_int_float_precision_symmetric() {
        // Float-vs-Integer should be the reverse of Integer-vs-Float.
        let i = SqliteValue::Integer(i64::MAX);
        let f = SqliteValue::Float(9_223_372_036_854_775_808.0);
        assert_eq!(f.partial_cmp(&i), Some(Ordering::Greater));
    }

    #[test]
    fn test_int_float_exact_representation() {
        // For exactly representable values, equality still works.
        let i = SqliteValue::Integer(42);
        let f = SqliteValue::Float(42.0);
        assert_eq!(i.partial_cmp(&f), Some(Ordering::Equal));
        assert_eq!(f.partial_cmp(&i), Some(Ordering::Equal));

        // Integer 3 vs Float 3.5 — Integer is less.
        let i = SqliteValue::Integer(3);
        let f = SqliteValue::Float(3.5);
        assert_eq!(i.partial_cmp(&f), Some(Ordering::Less));
        assert_eq!(f.partial_cmp(&i), Some(Ordering::Greater));
    }

    #[test]
    fn from_conversions() {
        assert_eq!(SqliteValue::from(42i64).as_integer(), Some(42));
        assert_eq!(SqliteValue::from(42i32).as_integer(), Some(42));
        assert_eq!(SqliteValue::from(1.5f64).as_float(), Some(1.5));
        assert_eq!(SqliteValue::from("hello").as_text(), Some("hello"));
        assert_eq!(
            SqliteValue::from(String::from("world")).as_text(),
            Some("world")
        );
        assert_eq!(SqliteValue::from(vec![1u8, 2]).as_blob(), Some(&[1, 2][..]));
        assert!(SqliteValue::from(None::<i64>).is_null());
        assert_eq!(SqliteValue::from(Some(42i64)).as_integer(), Some(42));
    }

    #[test]
    fn affinity() {
        assert_eq!(SqliteValue::Null.affinity(), TypeAffinity::Blob);
        assert_eq!(SqliteValue::Integer(0).affinity(), TypeAffinity::Integer);
        assert_eq!(SqliteValue::Float(0.0).affinity(), TypeAffinity::Real);
        assert_eq!(
            SqliteValue::Text(SmallText::new("")).affinity(),
            TypeAffinity::Text
        );
        assert_eq!(
            SqliteValue::Blob(Arc::from(&[] as &[u8])).affinity(),
            TypeAffinity::Blob
        );
    }

    #[test]
    fn null_equality() {
        // In SQLite, NULL == NULL is false, but for sorting they are equal
        let a = SqliteValue::Null;
        let b = SqliteValue::Null;
        assert_eq!(a.partial_cmp(&b), Some(Ordering::Equal));
    }

    // ── bd-13r.1: Type Affinity Advisory + STRICT Enforcement ──

    #[test]
    fn test_storage_class_variants() {
        assert_eq!(SqliteValue::Null.storage_class(), StorageClass::Null);
        assert_eq!(
            SqliteValue::Integer(42).storage_class(),
            StorageClass::Integer
        );
        assert_eq!(SqliteValue::Float(3.14).storage_class(), StorageClass::Real);
        assert_eq!(
            SqliteValue::Text("hi".into()).storage_class(),
            StorageClass::Text
        );
        assert_eq!(
            SqliteValue::Blob(Arc::from([1u8].as_slice())).storage_class(),
            StorageClass::Blob
        );
    }

    #[test]
    fn test_type_affinity_advisory_text_into_integer_ok() {
        // INSERT TEXT "hello" into INTEGER-affinity column: text stays as text
        // (not a well-formed numeric literal).
        let val = SqliteValue::Text("hello".into());
        let coerced = val.apply_affinity(TypeAffinity::Integer);
        assert!(coerced.as_text().is_some());
        assert_eq!(coerced.as_text().unwrap(), "hello");

        // INSERT TEXT "42" into INTEGER-affinity column: coerced to integer.
        let val = SqliteValue::Text("42".into());
        let coerced = val.apply_affinity(TypeAffinity::Integer);
        assert_eq!(coerced.as_integer(), Some(42));
    }

    #[test]
    fn test_type_affinity_advisory_integer_into_text_ok() {
        // INSERT INTEGER 42 into TEXT-affinity column: coerced to text "42".
        let val = SqliteValue::Integer(42);
        let coerced = val.apply_affinity(TypeAffinity::Text);
        assert_eq!(coerced.as_text(), Some("42"));
    }

    #[test]
    fn test_type_affinity_comparison_coercion_matches_oracle() {
        // NUMERIC affinity coerces text "123" to integer.
        let val = SqliteValue::Text("123".into());
        let coerced = val.apply_affinity(TypeAffinity::Numeric);
        assert_eq!(coerced.as_integer(), Some(123));

        // NUMERIC affinity coerces text "3.14" to real.
        let val = SqliteValue::Text("3.14".into());
        let coerced = val.apply_affinity(TypeAffinity::Numeric);
        assert_eq!(coerced.as_float(), Some(3.14));

        // NUMERIC affinity leaves text "hello" as text.
        let val = SqliteValue::Text("hello".into());
        let coerced = val.apply_affinity(TypeAffinity::Numeric);
        assert!(coerced.as_text().is_some());

        // BLOB affinity never converts anything.
        let val = SqliteValue::Integer(42);
        let coerced = val.apply_affinity(TypeAffinity::Blob);
        assert_eq!(coerced.as_integer(), Some(42));

        // INTEGER affinity converts exact-integer floats to integer.
        let val = SqliteValue::Float(5.0);
        let coerced = val.apply_affinity(TypeAffinity::Integer);
        assert_eq!(coerced.as_integer(), Some(5));

        // INTEGER affinity keeps non-exact floats as float.
        let val = SqliteValue::Float(5.5);
        let coerced = val.apply_affinity(TypeAffinity::Integer);
        assert_eq!(coerced.as_float(), Some(5.5));

        // REAL affinity forces integers to float.
        let val = SqliteValue::Integer(7);
        let coerced = val.apply_affinity(TypeAffinity::Real);
        assert_eq!(coerced.as_float(), Some(7.0));

        // REAL affinity coerces text "9" to float 9.0.
        let val = SqliteValue::Text("9".into());
        let coerced = val.apply_affinity(TypeAffinity::Real);
        assert_eq!(coerced.as_float(), Some(9.0));
    }

    /// Same storage class and the same payload: float bits, text bytes, blob
    /// bytes. Stricter than `PartialEq`, which compares 1 and 1.0 equal.
    fn value_identical(a: &SqliteValue, b: &SqliteValue) -> bool {
        match (a, b) {
            (SqliteValue::Null, SqliteValue::Null) => true,
            (SqliteValue::Integer(x), SqliteValue::Integer(y)) => x == y,
            (SqliteValue::Float(x), SqliteValue::Float(y)) => x.to_bits() == y.to_bits(),
            (SqliteValue::Text(x), SqliteValue::Text(y)) => {
                x.as_bytes_direct() == y.as_bytes_direct()
            }
            (SqliteValue::Blob(x), SqliteValue::Blob(y)) => x[..] == y[..],
            _ => false,
        }
    }

    /// bd-i3csr.3: the Affinity opcode skips `apply_affinity` for a value
    /// `affinity_is_noop` accepts, so every accepted pair must come back
    /// identical, and the pairs that convert must be refused.
    #[test]
    fn test_affinity_is_noop_only_where_apply_affinity_returns_the_value() {
        let values = [
            SqliteValue::Null,
            SqliteValue::Integer(0),
            SqliteValue::Integer(7),
            SqliteValue::Integer(i64::MIN),
            SqliteValue::Integer(i64::MAX),
            SqliteValue::Float(0.0),
            SqliteValue::Float(-0.0),
            SqliteValue::Float(3.0),
            SqliteValue::Float(1.5),
            SqliteValue::Float(1e300),
            SqliteValue::Float(-9.223_372_036_854_776e18),
            SqliteValue::Float(f64::INFINITY),
            SqliteValue::Float(f64::NEG_INFINITY),
            SqliteValue::Float(f64::NAN),
            SqliteValue::Text("5".into()),
            SqliteValue::Text(" 5 ".into()),
            SqliteValue::Text("5.0".into()),
            SqliteValue::Text("0x10".into()),
            SqliteValue::Text("1e3".into()),
            SqliteValue::Text("abc".into()),
            SqliteValue::Text("".into()),
            SqliteValue::Text(SmallText::from_record_text_bytes(
                b"7\xff",
                TextEncoding::Utf8,
            )),
            SqliteValue::Blob(Arc::from(&b"5"[..])),
            SqliteValue::Blob(Arc::from(&b""[..])),
        ];
        let affinities = [
            TypeAffinity::Blob,
            TypeAffinity::Text,
            TypeAffinity::Numeric,
            TypeAffinity::Integer,
            TypeAffinity::Real,
        ];
        let mut accepted = 0;
        for value in &values {
            for &affinity in &affinities {
                if value.affinity_is_noop(affinity) {
                    accepted += 1;
                    let coerced = value.clone().apply_affinity(affinity);
                    assert!(
                        value_identical(value, &coerced),
                        "{value:?} under {affinity:?} is accepted but becomes {coerced:?}"
                    );
                }
            }
        }
        // Every value under BLOB, NULL / text / blob under TEXT, and so on:
        // the predicate must not be vacuous.
        assert!(
            accepted >= values.len() + 20,
            "only {accepted} pairs accepted"
        );

        // The conversions the opcode must still perform.
        let converting = [
            (SqliteValue::Integer(7), TypeAffinity::Text),
            (SqliteValue::Float(1.5), TypeAffinity::Text),
            (SqliteValue::Float(3.0), TypeAffinity::Integer),
            (SqliteValue::Float(3.0), TypeAffinity::Numeric),
            (SqliteValue::Float(-0.0), TypeAffinity::Real),
            (SqliteValue::Integer(7), TypeAffinity::Real),
            (SqliteValue::Text("5".into()), TypeAffinity::Integer),
            (SqliteValue::Text("5".into()), TypeAffinity::Numeric),
            (SqliteValue::Text("5".into()), TypeAffinity::Real),
        ];
        for (value, affinity) in converting {
            let coerced = value.clone().apply_affinity(affinity);
            assert!(
                !value_identical(&value, &coerced),
                "fixture: {value:?} under {affinity:?} must convert"
            );
            assert!(
                !value.affinity_is_noop(affinity),
                "{value:?} under {affinity:?} converts to {coerced:?} but is accepted"
            );
        }
    }

    #[test]
    fn test_cast_to_numeric_uses_sqlite_cast_rules() {
        assert_eq!(
            SqliteValue::Text(SmallText::new("123abc")).cast_to_numeric(),
            SqliteValue::Integer(123)
        );
        assert_eq!(
            SqliteValue::Text(SmallText::new("1.5e2abc")).cast_to_numeric(),
            SqliteValue::Integer(150)
        );
        assert_eq!(
            SqliteValue::Text(SmallText::new("abc")).cast_to_numeric(),
            SqliteValue::Integer(0)
        );
        assert_eq!(
            SqliteValue::Blob(Arc::from(b"123a".as_slice())).cast_to_numeric(),
            SqliteValue::Integer(123)
        );

        match SqliteValue::Text(SmallText::new("1e999")).cast_to_numeric() {
            SqliteValue::Float(value) => assert!(value.is_infinite() && value.is_sign_positive()),
            other => panic!("expected +inf REAL from NUMERIC cast, got {other:?}"),
        }
    }

    #[test]
    fn cast_to_converts_as_sqlite_does() {
        use TypeAffinity::{Blob, Integer, Numeric, Real, Text};

        let text = |s: &str| SqliteValue::Text(s.into());
        let blob = |b: &[u8]| SqliteValue::Blob(Arc::from(b));
        let raw = |b: &[u8]| SqliteValue::Text(SmallText::from_bytes(b));
        let utf8 = TextEncoding::Utf8;
        for (value, affinity, encoding, expected) in [
            // An INTEGER ends before a decimal point or an exponent and keeps
            // every digit an i64 has; what does not fit is cut to its bounds.
            (text("1e3"), Integer, utf8, SqliteValue::Integer(1)),
            (text(" -12.9x"), Integer, utf8, SqliteValue::Integer(-12)),
            (
                text("9007199254740993"),
                Integer,
                utf8,
                SqliteValue::Integer(9_007_199_254_740_993),
            ),
            (
                text("-9223372036854775809"),
                Integer,
                utf8,
                SqliteValue::Integer(i64::MIN),
            ),
            (text("1e999"), Real, utf8, SqliteValue::Float(f64::INFINITY)),
            (text("inf"), Real, utf8, SqliteValue::Float(0.0)),
            // Only the six ASCII spaces may precede a number.
            (text("\t\u{b}5"), Integer, utf8, SqliteValue::Integer(5)),
            (text("\u{a0}5"), Integer, utf8, SqliteValue::Integer(0)),
            (text("\u{a0}5"), Real, utf8, SqliteValue::Float(0.0)),
            // A BLOB is read as TEXT of the database, whole characters only.
            (blob(b"12\xff"), Integer, utf8, SqliteValue::Integer(12)),
            (
                blob(b"1\x002\x003"),
                Integer,
                TextEncoding::Utf16le,
                SqliteValue::Integer(12),
            ),
            (
                blob(b"\x003\0.\x005"),
                Real,
                TextEncoding::Utf16be,
                SqliteValue::Float(3.5),
            ),
            (blob(b"4.0"), Numeric, utf8, SqliteValue::Integer(4)),
            (SqliteValue::Float(1.5), Text, utf8, text("1.5")),
            (
                SqliteValue::Integer(12),
                Blob,
                TextEncoding::Utf16be,
                blob(b"\x001\x002"),
            ),
            (SqliteValue::Null, Blob, utf8, SqliteValue::Null),
        ] {
            let cast = value.clone().cast_to(affinity, encoding);
            assert!(
                value_identical(&cast, &expected),
                "CAST({value:?} AS {affinity:?}) in {encoding:?}: {cast:?}, not {expected:?}"
            );
        }

        // Neither TEXT nor BLOB is ever repaired on its way through a CAST.
        for value in [raw(b"a\xffb"), blob(b"a\xffb")] {
            let cast = value.cast_to(Text, utf8);
            assert_eq!(cast.typeof_str(), "text");
            assert_eq!(&*cast.text_bytes(), b"a\xffb");
        }
        assert!(value_identical(
            &raw(b"a\xffb").cast_to(Blob, utf8),
            &blob(b"a\xffb")
        ));
    }

    #[test]
    fn test_strict_table_rejects_text_into_integer() {
        let val = SqliteValue::Text("hello".into());
        let result = val.validate_strict(StrictColumnType::Integer);
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.expected, StrictColumnType::Integer);
        assert_eq!(err.actual, StorageClass::Text);
    }

    #[test]
    fn test_strict_table_allows_exact_type() {
        // INTEGER into INTEGER column: ok.
        let val = SqliteValue::Integer(42);
        assert!(val.validate_strict(StrictColumnType::Integer).is_ok());

        // REAL into REAL column: ok.
        let val = SqliteValue::Float(3.14);
        assert!(val.validate_strict(StrictColumnType::Real).is_ok());

        // TEXT into TEXT column: ok.
        let val = SqliteValue::Text("hello".into());
        assert!(val.validate_strict(StrictColumnType::Text).is_ok());

        // BLOB into BLOB column: ok.
        let val = SqliteValue::Blob(Arc::from([1u8, 2, 3].as_slice()));
        assert!(val.validate_strict(StrictColumnType::Blob).is_ok());

        // NULL into any STRICT column: ok (nullability enforced separately).
        assert!(
            SqliteValue::Null
                .validate_strict(StrictColumnType::Integer)
                .is_ok()
        );
        assert!(
            SqliteValue::Null
                .validate_strict(StrictColumnType::Text)
                .is_ok()
        );

        // ANY accepts everything.
        let val = SqliteValue::Integer(42);
        assert!(val.validate_strict(StrictColumnType::Any).is_ok());
        let val = SqliteValue::Text("hi".into());
        assert!(val.validate_strict(StrictColumnType::Any).is_ok());
    }

    #[test]
    fn test_strict_real_accepts_integer_with_coercion() {
        // STRICT REAL column accepts INTEGER and coerces to float.
        let val = SqliteValue::Integer(42);
        let result = val.validate_strict(StrictColumnType::Real).unwrap();
        assert_eq!(result.as_float(), Some(42.0));
    }

    #[test]
    fn test_strict_rejects_wrong_storage_classes() {
        // REAL into INTEGER column: rejected.
        assert!(
            SqliteValue::Float(3.14)
                .validate_strict(StrictColumnType::Integer)
                .is_err()
        );

        // BLOB into TEXT column: rejected.
        assert!(
            SqliteValue::Blob(Arc::from([1u8].as_slice()))
                .validate_strict(StrictColumnType::Text)
                .is_err()
        );

        // GH #272: INTEGER into a STRICT TEXT column coerces to its text form.
        assert_eq!(
            SqliteValue::Integer(1)
                .validate_strict(StrictColumnType::Text)
                .unwrap(),
            SqliteValue::Text("1".into())
        );

        // TEXT into BLOB column: rejected.
        assert!(
            SqliteValue::Text("x".into())
                .validate_strict(StrictColumnType::Blob)
                .is_err()
        );
    }

    #[test]
    fn test_strict_column_type_parsing() {
        assert_eq!(
            StrictColumnType::from_type_name("INT"),
            Some(StrictColumnType::Integer)
        );
        assert_eq!(
            StrictColumnType::from_type_name("INTEGER"),
            Some(StrictColumnType::Integer)
        );
        assert_eq!(
            StrictColumnType::from_type_name("REAL"),
            Some(StrictColumnType::Real)
        );
        assert_eq!(
            StrictColumnType::from_type_name("TEXT"),
            Some(StrictColumnType::Text)
        );
        assert_eq!(
            StrictColumnType::from_type_name("BLOB"),
            Some(StrictColumnType::Blob)
        );
        assert_eq!(
            StrictColumnType::from_type_name("ANY"),
            Some(StrictColumnType::Any)
        );
        // Invalid type name in STRICT mode.
        assert_eq!(StrictColumnType::from_type_name("VARCHAR(255)"), None);
        assert_eq!(StrictColumnType::from_type_name("NUMERIC"), None);
    }

    #[test]
    fn test_affinity_advisory_never_rejects() {
        // Advisory affinity NEVER rejects a value. All combinations must succeed.
        let values = vec![
            SqliteValue::Null,
            SqliteValue::Integer(42),
            SqliteValue::Float(3.14),
            SqliteValue::Text("hello".into()),
            SqliteValue::Blob(Arc::from([0xDE, 0xAD].as_slice())),
        ];
        let affinities = [
            TypeAffinity::Integer,
            TypeAffinity::Text,
            TypeAffinity::Blob,
            TypeAffinity::Real,
            TypeAffinity::Numeric,
        ];
        for val in &values {
            for aff in &affinities {
                // apply_affinity is infallible - it always returns a value.
                let _ = val.clone().apply_affinity(*aff);
            }
        }
    }

    // ── bd-13r.2: UNIQUE NULL Semantics (NULL != NULL) ──

    #[test]
    fn test_unique_allows_multiple_nulls_single_column() {
        // In UNIQUE columns, NULL != NULL: two NULLs are never duplicates.
        let a = SqliteValue::Null;
        let b = SqliteValue::Null;
        assert!(!a.unique_eq(&b));
    }

    #[test]
    fn test_unique_allows_multiple_nulls_multi_column_partial_null() {
        // UNIQUE(a,b): (NULL,1) and (NULL,1) are NOT duplicates because
        // any NULL component makes the whole key non-duplicate.
        let row_a = [SqliteValue::Null, SqliteValue::Integer(1)];
        let row_b = [SqliteValue::Null, SqliteValue::Integer(1)];
        assert!(!unique_key_duplicates(&row_a, &row_b));

        // UNIQUE(a,b): (1,NULL) and (1,NULL) are NOT duplicates.
        let row_a = [SqliteValue::Integer(1), SqliteValue::Null];
        let row_b = [SqliteValue::Integer(1), SqliteValue::Null];
        assert!(!unique_key_duplicates(&row_a, &row_b));

        // UNIQUE(a,b): (NULL,NULL) and (NULL,NULL) are NOT duplicates.
        let row_a = [SqliteValue::Null, SqliteValue::Null];
        let row_b = [SqliteValue::Null, SqliteValue::Null];
        assert!(!unique_key_duplicates(&row_a, &row_b));
    }

    #[test]
    fn test_unique_rejects_duplicate_non_null() {
        // Two identical non-NULL values ARE duplicates.
        let a = SqliteValue::Integer(42);
        let b = SqliteValue::Integer(42);
        assert!(a.unique_eq(&b));

        // Composite: (1, "hello") and (1, "hello") ARE duplicates.
        let row_a = [SqliteValue::Integer(1), SqliteValue::Text("hello".into())];
        let row_b = [SqliteValue::Integer(1), SqliteValue::Text("hello".into())];
        assert!(unique_key_duplicates(&row_a, &row_b));

        // Different values are NOT duplicates.
        let row_a = [SqliteValue::Integer(1), SqliteValue::Text("hello".into())];
        let row_b = [SqliteValue::Integer(1), SqliteValue::Text("world".into())];
        assert!(!unique_key_duplicates(&row_a, &row_b));
    }

    #[test]
    fn test_unique_null_vs_non_null_distinct() {
        // NULL and a non-NULL value are never duplicates.
        let a = SqliteValue::Null;
        let b = SqliteValue::Integer(1);
        assert!(!a.unique_eq(&b));
        assert!(!b.unique_eq(&a));

        // Composite: (NULL, 1) and (2, 1) are not duplicates (different first element).
        let row_a = [SqliteValue::Null, SqliteValue::Integer(1)];
        let row_b = [SqliteValue::Integer(2), SqliteValue::Integer(1)];
        assert!(!unique_key_duplicates(&row_a, &row_b));
    }

    // ── bd-13r.4: Integer Overflow Semantics (Expr vs sum()) ──

    #[test]
    #[allow(clippy::cast_precision_loss)]
    fn test_integer_overflow_promotes_real_expr_add() {
        let max = SqliteValue::Integer(i64::MAX);
        let one = SqliteValue::Integer(1);
        let result = max.sql_add(&one);
        // Overflow promotes to REAL (not integer).
        assert!(result.as_integer().is_none());
        assert!(result.as_float().is_some());
        // The float value is approximately i64::MAX + 1.
        assert!(result.as_float().unwrap() >= i64::MAX as f64);
    }

    #[test]
    fn test_integer_overflow_promotes_real_expr_mul() {
        let max = SqliteValue::Integer(i64::MAX);
        let two = SqliteValue::Integer(2);
        let result = max.sql_mul(&two);
        // Overflow promotes to REAL.
        assert!(result.as_float().is_some());
    }

    #[test]
    fn test_integer_overflow_promotes_real_expr_sub() {
        let min = SqliteValue::Integer(i64::MIN);
        let one = SqliteValue::Integer(1);
        let result = min.sql_sub(&one);
        // Underflow promotes to REAL.
        assert!(result.as_float().is_some());
    }

    #[test]
    fn test_sql_negate_converts_text_and_blob_as_stock() {
        // Stock 3.54.1: SELECT -v over these values (scratch hunt/t191/p1.sql).
        let blob = SqliteValue::Blob(Arc::from(&b"5"[..]));
        assert_eq!(
            SqliteValue::Text("5".into()).sql_negate(),
            SqliteValue::Integer(-5)
        );
        assert_eq!(
            SqliteValue::Text(" 7 ".into()).sql_negate(),
            SqliteValue::Integer(-7)
        );
        assert_eq!(
            SqliteValue::Text("abc".into()).sql_negate(),
            SqliteValue::Integer(0)
        );
        assert_eq!(
            SqliteValue::Text("1.5".into()).sql_negate(),
            SqliteValue::Float(-1.5)
        );
        assert_eq!(blob.sql_negate(), SqliteValue::Integer(-5));
        assert_eq!(
            SqliteValue::Integer(3).sql_negate(),
            SqliteValue::Integer(-3)
        );
        assert_eq!(
            SqliteValue::Float(2.5).sql_negate(),
            SqliteValue::Float(-2.5)
        );
        assert!(SqliteValue::Null.sql_negate().is_null());
        // -i64::MIN does not fit: REAL 9223372036854775808.
        assert_eq!(
            SqliteValue::Integer(i64::MIN).sql_negate(),
            SqliteValue::Float(9_223_372_036_854_775_808.0)
        );
    }

    #[test]
    fn test_sum_overflow_errors() {
        let mut acc = SumAccumulator::new();
        acc.accumulate(&SqliteValue::Integer(i64::MAX));
        acc.accumulate(&SqliteValue::Integer(1));
        let result = acc.finish();
        assert!(result.is_err());
    }

    #[test]
    fn test_sum_overflow_then_float_returns_real() {
        let mut acc = SumAccumulator::new();
        acc.accumulate(&SqliteValue::Integer(i64::MAX));
        acc.accumulate(&SqliteValue::Integer(1));
        acc.accumulate(&SqliteValue::Float(0.5));
        let result = acc.finish().unwrap();
        assert!(matches!(result, SqliteValue::Float(_)));
    }

    #[test]
    fn test_sum_text_integer_literals_stay_integer() {
        let mut acc = SumAccumulator::new();
        acc.accumulate(&SqliteValue::Text(SmallText::new("1")));
        acc.accumulate(&SqliteValue::Text(SmallText::new("2")));
        let result = acc.finish().unwrap();
        assert_eq!(result.as_integer(), Some(3));
    }

    #[test]
    fn test_sum_non_numeric_text_returns_real_zero() {
        let mut acc = SumAccumulator::new();
        acc.accumulate(&SqliteValue::Text(SmallText::new("abc")));
        let result = acc.finish().unwrap();
        assert_eq!(result.as_float(), Some(0.0));
    }

    #[test]
    fn test_no_overflow_stays_integer() {
        // Non-overflow addition stays INTEGER.
        let a = SqliteValue::Integer(100);
        let b = SqliteValue::Integer(200);
        let result = a.sql_add(&b);
        assert_eq!(result.as_integer(), Some(300));

        // Non-overflow multiplication stays INTEGER.
        let result = SqliteValue::Integer(7).sql_mul(&SqliteValue::Integer(6));
        assert_eq!(result.as_integer(), Some(42));

        // Non-overflow subtraction stays INTEGER.
        let result = SqliteValue::Integer(50).sql_sub(&SqliteValue::Integer(8));
        assert_eq!(result.as_integer(), Some(42));
    }

    #[test]
    fn test_sum_null_only_returns_null() {
        let mut acc = SumAccumulator::new();
        acc.accumulate(&SqliteValue::Null);
        acc.accumulate(&SqliteValue::Null);
        let result = acc.finish().unwrap();
        assert!(result.is_null());
    }

    #[test]
    fn test_sum_mixed_int_float() {
        let mut acc = SumAccumulator::new();
        acc.accumulate(&SqliteValue::Integer(10));
        acc.accumulate(&SqliteValue::Float(2.5));
        acc.accumulate(&SqliteValue::Integer(3));
        let result = acc.finish().unwrap();
        // Once float is seen, result is float.
        assert_eq!(result.as_float(), Some(15.5));
    }

    #[test]
    fn test_sum_integer_only() {
        let mut acc = SumAccumulator::new();
        acc.accumulate(&SqliteValue::Integer(10));
        acc.accumulate(&SqliteValue::Integer(20));
        acc.accumulate(&SqliteValue::Integer(30));
        let result = acc.finish().unwrap();
        assert_eq!(result.as_integer(), Some(60));
    }

    #[test]
    fn test_sql_arithmetic_null_propagation() {
        let n = SqliteValue::Null;
        let i = SqliteValue::Integer(42);
        assert!(n.sql_add(&i).is_null());
        assert!(i.sql_add(&n).is_null());
        assert!(n.sql_sub(&i).is_null());
        assert!(n.sql_mul(&i).is_null());
    }

    #[test]
    fn test_sql_inf_arithmetic_nan_normalized_to_null() {
        // +Inf + (-Inf) is NaN in IEEE-754 and must be normalized to NULL.
        let pos_inf = SqliteValue::Float(f64::INFINITY);
        let neg_inf = SqliteValue::Float(f64::NEG_INFINITY);
        assert!(pos_inf.sql_add(&neg_inf).is_null());

        // +Inf - +Inf is also NaN and must normalize to NULL.
        assert!(pos_inf.sql_sub(&pos_inf).is_null());
    }

    #[test]
    fn test_sql_mul_zero_times_inf_normalized_to_null() {
        // 0 * +Inf is NaN in IEEE-754 and must be normalized to NULL.
        let zero = SqliteValue::Float(0.0);
        let pos_inf = SqliteValue::Float(f64::INFINITY);
        assert!(zero.sql_mul(&pos_inf).is_null());
        assert!(
            SqliteValue::Integer(0).sql_mul(&pos_inf).is_null(),
            "mixed INTEGER/REAL multiplication should preserve NaN-to-NULL semantics"
        );
    }

    /// `SqliteValue`'s `==` compares like SQLite (INTEGER 0 equals REAL 0.0),
    /// so this compares `Debug` text: the storage class and the sign of a
    /// REAL zero must match too.
    fn assert_negations(cases: &[(SqliteValue, SqliteValue)]) {
        for (operand, expected) in cases {
            assert_eq!(
                format!("{:?}", operand.sql_negate()),
                format!("{expected:?}"),
                "-({operand:?})"
            );
        }
    }

    #[test]
    fn test_sql_negate_numerifies_text_and_blobs() {
        let text = |s: &str| SqliteValue::Text(s.into());
        let blob = |b: &[u8]| SqliteValue::Blob(b.to_vec().into());
        assert_negations(&[
            (text("12abc"), SqliteValue::Integer(-12)),
            (text(" 7 "), SqliteValue::Integer(-7)),
            (text("-5"), SqliteValue::Integer(5)),
            // No numeric prefix: INTEGER 0, never NULL (bd-inebh).
            (text("[1]"), SqliteValue::Integer(0)),
            (text("abc"), SqliteValue::Integer(0)),
            (text(""), SqliteValue::Integer(0)),
            (text("1e3x"), SqliteValue::Float(-1000.0)),
            (text("2.5"), SqliteValue::Float(-2.5)),
            // Integer text past i64 is REAL, as numericType() decides.
            (
                text("9223372036854775808"),
                SqliteValue::Float(-9_223_372_036_854_775_808.0),
            ),
            (blob(b"1"), SqliteValue::Integer(-1)),
            (blob(b"-5"), SqliteValue::Integer(5)),
            (blob(b""), SqliteValue::Integer(0)),
        ]);
    }

    #[test]
    fn test_sql_negate_numeric_operands() {
        assert_negations(&[
            (SqliteValue::Null, SqliteValue::Null),
            (SqliteValue::Integer(42), SqliteValue::Integer(-42)),
            (SqliteValue::Integer(-7), SqliteValue::Integer(7)),
            (
                SqliteValue::Integer(i64::MAX),
                SqliteValue::Integer(-i64::MAX),
            ),
            (
                SqliteValue::Integer(i64::MIN),
                SqliteValue::Float(9_223_372_036_854_775_808.0),
            ),
            (SqliteValue::Float(2.5), SqliteValue::Float(-2.5)),
            (SqliteValue::Float(0.0), SqliteValue::Float(0.0)),
            (SqliteValue::Float(-0.0), SqliteValue::Float(0.0)),
            (SqliteValue::Text("0.0".into()), SqliteValue::Float(0.0)),
            (
                SqliteValue::Blob(b"0.0".as_slice().into()),
                SqliteValue::Float(0.0),
            ),
        ]);
    }

    #[test]
    fn test_sql_mul_mixed_int_float_stays_real() {
        let left = SqliteValue::Integer(10);
        let right = SqliteValue::Float(0.25);
        assert_eq!(left.sql_mul(&right).as_float(), Some(2.5));
        assert_eq!(right.sql_mul(&left).as_float(), Some(2.5));
    }

    #[test]
    fn test_sql_inf_propagates_when_not_nan() {
        let pos_inf = SqliteValue::Float(f64::INFINITY);
        let one = SqliteValue::Integer(1);
        let add_result = pos_inf.sql_add(&one);
        assert!(
            matches!(add_result, SqliteValue::Float(v) if v.is_infinite() && v.is_sign_positive()),
            "expected +Inf propagation, got {add_result:?}"
        );

        let neg_inf = SqliteValue::Float(f64::NEG_INFINITY);
        let sub_result = neg_inf.sql_sub(&one);
        assert!(
            matches!(sub_result, SqliteValue::Float(v) if v.is_infinite() && v.is_sign_negative()),
            "expected -Inf propagation, got {sub_result:?}"
        );
    }

    #[test]
    fn test_from_f64_nan_normalizes_to_null() {
        let value = SqliteValue::from(f64::NAN);
        assert!(value.is_null());
    }

    #[test]
    fn test_inf_comparisons_against_finite_values() {
        let pos_inf = SqliteValue::Float(f64::INFINITY);
        let neg_inf = SqliteValue::Float(f64::NEG_INFINITY);
        let finite_hi = SqliteValue::Float(1.0e308);
        let finite_lo = SqliteValue::Float(-1.0e308);

        assert_eq!(pos_inf.partial_cmp(&finite_hi), Some(Ordering::Greater));
        assert_eq!(neg_inf.partial_cmp(&finite_lo), Some(Ordering::Less));
    }

    // ── bd-13r.7: Empty String vs NULL Semantics ──

    #[test]
    fn test_empty_string_is_not_null() {
        let empty = SqliteValue::Text(SmallText::new(""));
        // '' IS NULL → false.
        assert!(!empty.is_null());
        // '' IS NOT NULL → true (expressed as !is_null).
        assert!(!empty.is_null());
        // NULL IS NULL → true.
        assert!(SqliteValue::Null.is_null());
    }

    #[test]
    fn test_length_empty_string_zero() {
        let empty = SqliteValue::Text(SmallText::new(""));
        assert_eq!(empty.sql_length(), Some(0));
    }

    #[test]
    fn test_typeof_empty_string_text() {
        let empty = SqliteValue::Text(SmallText::new(""));
        assert_eq!(empty.typeof_str(), "text");
        // NULL has typeof "null".
        assert_eq!(SqliteValue::Null.typeof_str(), "null");
    }

    #[test]
    fn test_empty_string_comparisons() {
        let empty1 = SqliteValue::Text(SmallText::new(""));
        let empty2 = SqliteValue::Text(SmallText::new(""));
        // '' = '' → true.
        assert_eq!(empty1.partial_cmp(&empty2), Some(std::cmp::Ordering::Equal));

        // '' = NULL → NULL (comparison with NULL yields None/unknown).
        // In our PartialOrd, NULL and TEXT are different sort classes,
        // so NULL < TEXT (they are not equal).
        let null = SqliteValue::Null;
        assert_ne!(empty1.partial_cmp(&null), Some(std::cmp::Ordering::Equal));
    }

    #[test]
    fn test_typeof_all_variants() {
        assert_eq!(SqliteValue::Null.typeof_str(), "null");
        assert_eq!(SqliteValue::Integer(0).typeof_str(), "integer");
        assert_eq!(SqliteValue::Float(0.0).typeof_str(), "real");
        assert_eq!(SqliteValue::Text("x".into()).typeof_str(), "text");
        assert_eq!(
            SqliteValue::Blob(Arc::from(&[] as &[u8])).typeof_str(),
            "blob"
        );
    }

    #[test]
    fn test_sql_length_all_types() {
        // NULL → NULL (None).
        assert_eq!(SqliteValue::Null.sql_length(), None);
        // TEXT → character count.
        assert_eq!(SqliteValue::Text("hello".into()).sql_length(), Some(5));
        assert_eq!(SqliteValue::Text(SmallText::new("")).sql_length(), Some(0));
        // BLOB → byte count.
        assert_eq!(
            SqliteValue::Blob(Arc::from([1u8, 2, 3].as_slice())).sql_length(),
            Some(3)
        );
        // INTEGER → length of text representation.
        assert_eq!(SqliteValue::Integer(42).sql_length(), Some(2));
        // REAL → length of text representation.
        assert_eq!(SqliteValue::Float(3.14).sql_length(), Some(4)); // "3.14"
    }

    // ── bd-13r.6: LIKE Semantics (ASCII-only case folding) ──

    #[test]
    fn test_like_ascii_case_insensitive() {
        assert!(sql_like("A", "a", None));
        assert!(sql_like("a", "A", None));
        assert!(sql_like("hello", "HELLO", None));
        assert!(sql_like("HELLO", "hello", None));
        assert!(sql_like("HeLLo", "hEllO", None));
    }

    #[test]
    fn test_like_unicode_case_sensitive_without_icu() {
        // Without ICU, Unicode case folding does NOT occur.
        assert!(!sql_like("ä", "Ä", None));
        assert!(!sql_like("Ä", "ä", None));
        // But exact match works.
        assert!(sql_like("ä", "ä", None));
    }

    #[test]
    fn test_like_fast_path_does_not_fold_ascii_punctuation() {
        assert!(!sql_like("[", "{", None));
        assert!(!sql_like("@", "`", None));
    }

    #[test]
    fn test_like_escape_handling() {
        // Escape literal % with backslash.
        assert!(sql_like("100\\%", "100%", Some('\\')));
        assert!(!sql_like("100\\%", "100x", Some('\\')));

        // Escape literal _.
        assert!(sql_like("a\\_b", "a_b", Some('\\')));
        assert!(!sql_like("a\\_b", "axb", Some('\\')));
    }

    #[test]
    fn test_like_wildcards_basic() {
        // % matches zero or more characters.
        assert!(sql_like("%", "", None));
        assert!(sql_like("%", "anything", None));
        assert!(sql_like("a%", "abc", None));
        assert!(sql_like("%c", "abc", None));
        assert!(sql_like("a%c", "abc", None));
        assert!(sql_like("a%c", "aXYZc", None));
        assert!(!sql_like("a%c", "abd", None));

        // _ matches exactly one character.
        assert!(sql_like("_", "x", None));
        assert!(!sql_like("_", "", None));
        assert!(!sql_like("_", "xy", None));
        assert!(sql_like("a_c", "abc", None));
        assert!(!sql_like("a_c", "abbc", None));
    }

    #[test]
    fn test_like_combined_wildcards() {
        assert!(sql_like("%_", "a", None));
        assert!(!sql_like("%_", "", None));
        assert!(sql_like("_%_", "ab", None));
        assert!(!sql_like("_%_", "a", None));
        assert!(sql_like("%a%b%", "xaybz", None));
        assert!(!sql_like("%a%b%", "xyz", None));
    }

    #[test]
    fn test_like_exact_match() {
        assert!(sql_like("hello", "hello", None));
        assert!(!sql_like("hello", "world", None));
        assert!(sql_like("", "", None));
        assert!(!sql_like("a", "", None));
        assert!(!sql_like("", "a", None));
    }

    #[test]
    fn test_like_fast_path_repeated_percent_shapes() {
        assert!(sql_like("ab%%", "ABcd", None));
        assert!(sql_like("%%cd", "abCD", None));
        assert!(sql_like("%%bc%%", "xxBCyy", None));
        assert!(sql_like("%%%%", "anything", None));
    }

    #[test]
    fn test_like_fast_path_preserves_mixed_unicode_and_ascii_semantics() {
        assert!(sql_like("%éL%", "héllo", None));
        assert!(!sql_like("%Él%", "héllo", None));
        assert!(sql_like("Stra%", "straße", None));
    }

    #[test]
    fn test_like_contains_fast_path_handles_overlapping_matches() {
        assert!(sql_like("%ana%", "bananas", None));
        assert!(sql_like("%NAN%", "baNanas", None));
        assert!(!sql_like("%ananasx%", "bananas", None));
    }

    #[test]
    fn test_like_contains_fast_path_preserves_non_ascii_byte_matching() {
        assert!(sql_like("%ß%", "straße", None));
        assert!(!sql_like("%SS%", "straße", None));
    }

    #[test]
    fn test_bd_6lhtj_like_escape_and_wildcard_rules_match_sqlite() {
        // SQLite 3.54.1 answers (sq354 oracle). An ESCAPE that is `%` or `_`
        // turns that wildcard off.
        assert!(sql_like("a%%", "a%", Some('%')));
        assert!(!sql_like("a%", "ab", Some('%')));
        assert!(sql_like("a__", "a_", Some('_')));
        assert!(!sql_like("a_", "ab", Some('_')));
        assert!(sql_like("%__", "a_", Some('_')));
        // A trailing ESCAPE matches nothing, even after a wildcard.
        assert!(!sql_like("a%_", "ab", Some('_')));
        assert!(!sql_like("a%\\", "abc", Some('\\')));
        assert!(!sql_like("a\\", "a\\", Some('\\')));
        assert!(sql_like("%\\%", "a%", Some('\\')));
        assert!(!sql_like("%\\_b", "aXb", Some('\\')));
        assert!(sql_like("%\\_b", "a_b", Some('\\')));
        // Only ASCII folds, after a wildcard too.
        assert!(!sql_like("àb", "ÀB", None));
        assert!(sql_like("àb", "àB", None));
        assert!(!sql_like("%à", "xÀ", None));
        assert!(sql_like("%àB", "xàb", None));
        // case_sensitive_like = ON folds nothing.
        assert!(!sql_like_cased("a%B", "aXb", None, true));
        assert!(sql_like_cased("a%b", "aXb", None, true));
    }

    #[test]
    fn test_bd_6lhtj_glob_reads_classes_as_sqlite_does() {
        assert!(sql_glob("a[5-0]c", "a5c"));
        assert!(!sql_glob("a[5-0]c", "a3c"));
        assert!(!sql_glob("a[5-0]c", "a0c"));
        assert!(sql_glob("[]-a]", "-"));
        assert!(!sql_glob("[]-a]", "^"));
        assert!(sql_glob("[a-c-e]", "-"));
        assert!(!sql_glob("[a-c-e]", "d"));
        assert!(sql_glob("[^]]", "x"));
        assert!(!sql_glob("[^]]", "]"));
        assert!(!sql_glob("*[a", "a"));
        assert!(!sql_glob("ABC", "abc"));
        assert!(sql_glob("?*?c", "abc"));
        // `%` and `_` are plain characters to GLOB, `*` and `?` to LIKE.
        assert!(!sql_glob("a%", "ab"));
        assert!(sql_glob("a%", "a%"));
        assert!(!sql_like("a*", "ab", None));
    }

    #[test]
    fn test_bd_6lhtj_wildcard_runs_do_not_backtrack_exponentially() {
        // Before bd-6lhtj every wildcard retried every place, so this took
        // well over a minute; the answer (no `b`, so no match) must come at
        // once, and the same shape with the `b` must match.
        let started = std::time::Instant::now();
        let text = "a".repeat(60);
        assert!(!sql_like(&format!("{}%b", "%a".repeat(16)), &text, None));
        assert!(!sql_glob(&format!("{}*b", "*a".repeat(16)), &text));
        assert!(sql_like(
            &format!("{}%b", "%a".repeat(16)),
            &format!("{text}b"),
            None
        ));
        assert!(sql_glob(
            &format!("{}*?b", "*a".repeat(16)),
            &format!("{text}b")
        ));
        assert!(!sql_glob(
            &format!("{}*?b", "*a".repeat(16)),
            &format!("a{}b", "x".repeat(59))
        ));
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "took {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn test_bd_6lhtj_pattern_length_limit_is_50000_bytes() {
        assert!(!sql_pattern_too_long(50_000));
        assert!(sql_pattern_too_long(50_001));
        // An over-limit pattern takes no fast path, so like() sees it.
        let over = "a".repeat(50_001);
        assert!(classify_sql_like_fast_path(&over, None).is_none());
        assert!(classify_sql_like_fast_path(&"a".repeat(50_000), None).is_some());
    }

    #[test]
    fn test_bd_7h6sa_like_glob_read_operands_up_to_nul() {
        assert_eq!(text_before_nul("ab\0c\0"), "ab");
        assert_eq!(text_before_nul("abc"), "abc");
        // The general matchers: pattern and string end at their first NUL.
        assert!(sql_like("a", "a\0b", None));
        assert!(sql_like("a\0x", "a", None));
        assert!(!sql_like("a%b", "a\0b", None));
        assert!(sql_like("a_", "ab\0", None));
        assert!(!sql_like("a_", "a\0b", None));
        assert!(sql_glob("a", "a\0b"));
        assert!(sql_glob("a*\0q", "abc"));
        assert!(sql_like("\0abc", "", None));
        // A pattern holding a NUL takes no fast path.
        assert!(classify_sql_like_fast_path("a\0x", None).is_none());
        assert!(classify_sql_like_fast_path("%a\0%", None).is_none());
        // Each fast-path shape reads the string up to its first NUL.
        let shape = |pattern: &str, text: &str| {
            let (kind, literal) = classify_sql_like_fast_path(pattern, None).unwrap();
            let matched = sql_like_fast_path_matches(kind, literal, text);
            assert_eq!(
                SqlLikeFastPathMatcher::new(kind, literal).matches(text),
                matched,
                "{pattern:?} {text:?}"
            );
            assert_eq!(
                sql_like_fast_path_matches_cased(kind, literal, text, true),
                matched && !text.bytes().any(|byte| byte.is_ascii_uppercase()),
                "{pattern:?} {text:?} case-sensitive"
            );
            matched
        };
        assert!(shape("ab", "ab\0zz"));
        assert!(shape("ab", "AB\0"));
        assert!(!shape("ab", "a\0b"));
        assert!(!shape("ab", "ab\u{1}"));
        assert!(!shape("ab", "a"));
        assert!(shape("ab%", "ab\0"));
        assert!(!shape("ab%", "a\0b"));
        assert!(shape("%b", "ab\0"));
        assert!(!shape("%b", "a\0b"));
        assert!(shape("%x%", "xa\0"));
        assert!(!shape("%x%", "a\0xb"));
        assert!(!shape("%xy%", "x\0y"));
        assert!(shape("%", "\0ab"));
        // Controls: the same shapes without a NUL.
        assert!(shape("ab", "ab"));
        assert!(!shape("ab", "abzz"));
        assert!(shape("%b", "ab"));
        assert!(shape("%x%", "axb"));
    }

    // ── format_sqlite_float ────────────────────────────────────────────

    #[test]
    fn test_sqlite_float_altform2_digits_matches_stock_bd_ixizz() {
        // Oracle: bundled SQLite 3.53.2 printf('%!.40e', X). The public
        // string_printf_oracle keeper also compares these bound f64 values.
        fn check(f: f64, digits: &str, exp: i32) {
            let (d, e) =
                super::sqlite_float_altform2_digits(f, super::SqliteFloatRounding::Significant(41));
            assert_eq!(
                (String::from_utf8(d).unwrap().as_str(), e),
                (digits, exp),
                "sqlite_float_altform2_digits({f})"
            );
        }
        check(2.0 / 3.0, "66666666666666663", -1);
        check(1.0 / 3.0, "333333333333333315", -1);
        check(0.1, "1000000000000000056", -1);
        check(1.0 / 7.0, "142857142857142849", -1);
        check(1e300, "1000000000000000052", 300);
        check(2.5, "25", 0);
        check(5.0, "5", 0);
        check(100.0, "1", 2);
        check(0.5, "5", -1);
    }

    #[test]
    fn test_sqlite_float_fractional_rounding_carries_and_bounds() {
        use super::{SqliteFloatRounding, sqlite_float_altform2_digits};

        for (value, precision, digits, exponent) in [
            (0.5, 0, "1", 0),
            (-0.5, 0, "1", 0),
            (2.5, 0, "3", 0),
            (0.005, 2, "1", -2),
            (9.999, 2, "1", 1),
            (0.0, usize::MAX, "0", 0),
            (1.25, usize::MAX, "125", 0),
            (f64::NAN, 2, "0", 0),
            (f64::INFINITY, 2, "0", 0),
        ] {
            let decoded =
                sqlite_float_altform2_digits(value, SqliteFloatRounding::Fractional(precision));
            assert_eq!(decoded, (digits.as_bytes().to_vec(), exponent));
        }
        assert_eq!(
            sqlite_float_altform2_digits(1.25, SqliteFloatRounding::Significant(usize::MAX)),
            (b"125".to_vec(), 0),
        );
    }

    #[test]
    fn test_format_sqlite_float_whole_number() {
        assert_eq!(format_sqlite_float(120.0), "120.0");
        assert_eq!(format_sqlite_float(0.0), "0.0");
        assert_eq!(format_sqlite_float(-42.0), "-42.0");
        assert_eq!(format_sqlite_float(1.0), "1.0");
    }

    #[test]
    fn test_format_sqlite_float_fractional() {
        assert_eq!(format_sqlite_float(3.14), "3.14");
        assert_eq!(format_sqlite_float(0.5), "0.5");
        assert_eq!(format_sqlite_float(-0.001), "-0.001");
    }

    #[test]
    fn test_format_sqlite_float_special() {
        assert_eq!(format_sqlite_float(f64::NAN), "NaN");
        assert_eq!(format_sqlite_float(f64::INFINITY), "Inf");
        assert_eq!(format_sqlite_float(f64::NEG_INFINITY), "-Inf");
    }

    #[test]
    fn test_format_sqlite_float_negative_zero() {
        // SQLite CAST(... AS TEXT) normalizes both zero signs to "0.0".
        assert_eq!(format_sqlite_float(-0.0), "0.0");
        assert_eq!(format_sqlite_float(0.0), "0.0");
    }

    #[test]
    fn test_format_sqlite_float_matches_sqlite_17_digit_text_contract() {
        assert_eq!(format_sqlite_float(0.1 + 0.2), "0.30000000000000004");
        assert_eq!(format_sqlite_float(1.0 / 3.0), "0.33333333333333332");
        assert_eq!(format_sqlite_float(2.0 / 3.0), "0.66666666666666663");
        assert_eq!(format_sqlite_float(1.5e16), "15000000000000000.0");
        assert_eq!(
            format_sqlite_float(123_456_789_012_345.6),
            "123456789012345.59"
        );
        assert_eq!(format_sqlite_float(1.0e308), "1.0e+308");
        assert_eq!(format_sqlite_float(1.0e-308), "1.0e-308");
        assert_eq!(
            format_sqlite_float(9.223_372_036_854_776e18),
            "9.2233720368547758e+18"
        );
    }

    /// bd-7p5z3(b): `%!.20g` is what the sqlite3 shell's `.mode quote` emits
    /// for REAL columns. Every expected string below was produced by
    /// `SELECT printf('%!.20g', ?)` on the bundled SQLite 3.53.2 (the
    /// workspace rusqlite oracle) — NOT by a C-library `%.20g`, which would
    /// print `0.10000000000000000555`.
    #[test]
    fn test_format_sqlite_float_g_20_matches_stock_quote_mode_bd_7p5z3() {
        let oracle: [(f64, &str); 26] = [
            (0.1, "0.1000000000000000056"),
            (-0.1, "-0.1000000000000000056"),
            (3.14159, "3.14158999999999988"),
            (0.1 + 0.2, "0.300000000000000044"),
            (2.0 / 3.0, "0.66666666666666663"),
            (0.999_999_999_999_999_9, "0.999999999999999889"),
            (1.0, "1.0"),
            (100.0, "100.0"),
            (-2.5, "-2.5"),
            (0.5, "0.5"),
            (1.25, "1.25"),
            (0.0, "0.0"),
            (-0.0, "0.0"),
            (1.5e10, "15000000000.0"),
            (123_456_789_012_345_678.0, "123456789012345680.0"),
            (12_345_678_901_234_567_890.0, "12345678901234567170.0"),
            (1e15, "1000000000000000.0"),
            (1e19, "10000000000000000000.0"),
            (1e20, "1.0e+20"),
            (1e21, "1.0e+21"),
            (0.0001, "0.0001000000000000000048"),
            (0.000_01, "1.000000000000000082e-05"),
            (1e-7, "9.99999999999999955e-08"),
            (1e300, "1.000000000000000052e+300"),
            (-1e-300, "-1.000000000000000025e-300"),
            (5e-324, "4.94065645841246544e-324"),
        ];
        for (value, expected) in oracle {
            assert_eq!(
                format_sqlite_float_g(value, 20),
                expected,
                "format_sqlite_float_g({value:e}, 20)"
            );
        }
        assert_eq!(
            format_sqlite_float_g(2.225_073_858_507_201_4e-308, 20),
            "2.22507385850720138e-308"
        );
        assert_eq!(
            format_sqlite_float_g(1.797_693_134_862_315_7e308, 20),
            "1.797693134862315708e+308"
        );
        assert_eq!(format_sqlite_float_g(f64::INFINITY, 20), "Inf");
        assert_eq!(format_sqlite_float_g(f64::NEG_INFINITY, 20), "-Inf");
        assert_eq!(format_sqlite_float_g(f64::NAN, 20), "NaN");
    }

    /// `format_sqlite_float_g` rounds when the requested precision is below
    /// the 18-19 digits the exact decode carries, and carries into a new
    /// leading digit like stock (`%!.5g` of `99999.5` is `1.0e+05`). Oracle:
    /// bundled SQLite 3.53.2 `printf`.
    #[test]
    fn test_format_sqlite_float_g_lower_precisions_round_like_stock() {
        assert_eq!(format_sqlite_float_g(0.1, 15), "0.1");
        assert_eq!(format_sqlite_float_g(0.1 + 0.2, 15), "0.3");
        assert_eq!(format_sqlite_float_g(1e300, 15), "1.0e+300");
        assert_eq!(format_sqlite_float_g(0.999_999_999_999_999_9, 15), "1.0");
        assert_eq!(
            format_sqlite_float_g(123_456_789.123_456_79, 15),
            "123456789.123457"
        );
        assert_eq!(format_sqlite_float_g(0.1, 5), "0.1");
        assert_eq!(format_sqlite_float_g(99_999.5, 5), "1.0e+05");
        assert_eq!(format_sqlite_float_g(0.000_012_345_678, 5), "1.2346e-05");
        assert_eq!(format_sqlite_float_g(123_456.0, 5), "1.2346e+05");
        assert_eq!(format_sqlite_float_g(1e20, 5), "1.0e+20");
        assert_eq!(format_sqlite_float_g(9.6, 1), "1.0e+01");
        assert_eq!(format_sqlite_float_g(0.96, 1), "1.0");
        assert_eq!(format_sqlite_float_g(2.5, 1), "3.0");
        assert_eq!(format_sqlite_float_g(3.5, 1), "4.0");
        // `%!.0g` is `%!.1g` in stock.
        assert_eq!(format_sqlite_float_g(2.5, 0), "3.0");
    }

    /// The default REAL-to-TEXT path is the `precision == 17` instance of the
    /// generalized formatter, byte for byte.
    #[test]
    fn test_format_sqlite_float_is_the_17_digit_instance() {
        for value in [
            0.1,
            0.1 + 0.2,
            1.0 / 3.0,
            49.47,
            1.5e16,
            1e17,
            123_456_789_012_345.6,
            1.0e308,
            1.0e-308,
            5e-324,
            9.223_372_036_854_776e18,
            -0.0,
            0.0,
            -2.5,
        ] {
            assert_eq!(
                format_sqlite_float(value),
                format_sqlite_float_g(value, 17),
                "value {value:e}"
            );
        }
        assert_eq!(format_sqlite_float_g(49.47, 17), "49.47");
        assert_eq!(format_sqlite_float_g(1e17, 17), "1.0e+17");
    }

    #[test]
    fn test_float_to_text_includes_decimal_point() {
        let v = SqliteValue::Float(100.0);
        assert_eq!(v.to_text(), "100.0");
        let v = SqliteValue::Float(3.14);
        assert_eq!(v.to_text(), "3.14");
    }

    // ── scan_numeric_prefix ──────────────────────────────────────────

    #[test]
    fn test_scan_numeric_prefix_bare_dot() {
        // A bare "." has no digits — not a numeric prefix.
        assert_eq!(scan_numeric_prefix(b"."), 0);
        assert_eq!(scan_numeric_prefix(b"-."), 0);
        assert_eq!(scan_numeric_prefix(b"+."), 0);
        assert_eq!(scan_numeric_prefix(b"..1"), 0);
    }

    #[test]
    fn test_scan_numeric_prefix_valid() {
        assert_eq!(scan_numeric_prefix(b"123"), 3);
        assert_eq!(scan_numeric_prefix(b"3.14"), 4);
        assert_eq!(scan_numeric_prefix(b".5"), 2);
        assert_eq!(scan_numeric_prefix(b"1e10"), 4);
        assert_eq!(scan_numeric_prefix(b"-42abc"), 3);
        assert_eq!(scan_numeric_prefix(b"+.5x"), 3);
        assert_eq!(scan_numeric_prefix(b"0.0"), 3);
    }

    #[test]
    fn test_scan_numeric_prefix_empty_and_non_numeric() {
        assert_eq!(scan_numeric_prefix(b""), 0);
        assert_eq!(scan_numeric_prefix(b"abc"), 0);
        assert_eq!(scan_numeric_prefix(b"+"), 0);
        assert_eq!(scan_numeric_prefix(b"-"), 0);
    }

    #[test]
    fn integer_conversion_preserves_digits_and_ignores_real_suffixes() {
        let cases = [
            ("9007199254740993", 9_007_199_254_740_993),
            ("9223372036854775806", i64::MAX - 1),
            ("-9223372036854775807", i64::MIN + 1),
            ("9223372036854775807", i64::MAX),
            ("-9223372036854775808", i64::MIN),
            ("9223372036854775808", i64::MAX),
            ("-9223372036854775809", i64::MIN),
            ("123e+5", 123),
            ("123e-5", 123),
            ("-123.9e+5", -123),
            (".9e2", 0),
            ("+", 0),
            ("-", 0),
            ("", 0),
            (" \t\n\x0b\x0c\r+42tail", 42),
            ("\u{00a0}42", 0),
            ("12\0 34", 12),
        ];
        for (input, expected) in cases {
            assert_eq!(SqliteValue::from(input).to_integer(), expected, "{input:?}");
            assert_eq!(
                SqliteValue::Blob(Arc::from(input.as_bytes())).to_integer(),
                expected,
                "blob {input:?}",
            );
        }
        let raw = b"9007199254740993\xff";
        assert_eq!(parse_integer_prefix_bytes(raw), 9_007_199_254_740_993);
        assert_eq!(
            SqliteValue::Text(SmallText::from_bytes(raw)).to_integer(),
            9_007_199_254_740_993,
        );
        for (sign, expected) in [("", i64::MAX), ("-", i64::MIN)] {
            let input = format!("{sign}{}", "9".repeat(4096));
            assert_eq!(SqliteValue::from(input).to_integer(), expected);
        }
    }

    proptest::proptest! {
        #[test]
        fn integer_conversion_roundtrips_all_i64_values(
            value in proptest::prelude::any::<i64>(),
        ) {
            let text = value.to_string();
            proptest::prop_assert_eq!(parse_integer_prefix(&text), value);
            proptest::prop_assert_eq!(
                SqliteValue::Blob(Arc::from(text.as_bytes())).to_integer(),
                value,
            );
        }
    }

    #[test]
    fn real_integer_affinity_and_strict_reject_endpoint_rounding() {
        for value in [
            -9_223_372_036_854_775_808.0,
            9_223_372_036_854_775_808.0,
            f64::NEG_INFINITY,
            f64::INFINITY,
            3.5,
        ] {
            for affinity in [TypeAffinity::Integer, TypeAffinity::Numeric] {
                let coerced = SqliteValue::Float(value).apply_affinity(affinity);
                assert_eq!(coerced.as_float(), Some(value), "{affinity:?}: {value}");
                assert!(coerced.validate_strict(StrictColumnType::Integer).is_err());
            }
            let error = SqliteValue::Float(value)
                .validate_strict(StrictColumnType::Integer)
                .expect_err("REAL must not saturate into a STRICT INTEGER");
            assert_eq!(error.actual, StorageClass::Real);
        }
        assert!(
            SqliteValue::Float(f64::NAN)
                .validate_strict(StrictColumnType::Integer)
                .is_err()
        );
        for (value, expected) in [
            (-9_223_372_036_854_774_784.0, -9_223_372_036_854_774_784_i64),
            (9_223_372_036_854_774_784.0, 9_223_372_036_854_774_784_i64),
            (3.0, 3),
            (-0.0, 0),
        ] {
            assert_eq!(
                SqliteValue::Float(value)
                    .validate_strict(StrictColumnType::Integer)
                    .unwrap()
                    .as_integer(),
                Some(expected),
            );
        }
        for value in [i64::MIN, i64::MAX] {
            for input in [
                SqliteValue::Integer(value),
                SqliteValue::from(value.to_string()),
            ] {
                assert_eq!(
                    input
                        .validate_strict(StrictColumnType::Integer)
                        .unwrap()
                        .as_integer(),
                    Some(value),
                );
            }
        }
        for text in ["-9223372036854775808.0", "9223372036854775807.0"] {
            let value = SqliteValue::from(text).apply_affinity(TypeAffinity::Integer);
            assert!(value.as_float().is_some());
            assert!(value.validate_strict(StrictColumnType::Integer).is_err());
        }
    }

    #[test]
    fn numeric_cast_keeps_real_syntax_outside_the_signed_51_bit_range() {
        for (text, expected_type) in [
            ("2251799813685247.0", "integer"),
            ("2251799813685248.0", "real"),
            ("-2251799813685248.0", "integer"),
            ("-2251799813685249.0", "real"),
            ("9007199254740992.0", "real"),
            ("2251799813685248", "integer"),
            ("9223372036854775807", "integer"),
            ("-9223372036854775808", "integer"),
        ] {
            for value in [
                SqliteValue::from(text),
                SqliteValue::Blob(Arc::from(text.as_bytes())),
            ] {
                assert_eq!(
                    value.cast_to_numeric().typeof_str(),
                    expected_type,
                    "{text}"
                );
            }
        }
        // Affinity and CAST deliberately differ here.
        assert_eq!(
            SqliteValue::from("2251799813685248.0")
                .apply_affinity(TypeAffinity::Numeric)
                .as_integer(),
            Some(2_251_799_813_685_248),
        );
    }

    #[test]
    fn arithmetic_promotes_out_of_range_integer_prefixes_to_real() {
        for (text, expected) in [
            ("9223372036854775808", 9_223_372_036_854_775_808.0),
            ("-9223372036854775809", -9_223_372_036_854_775_808.0),
            ("9223372036854775808tail", 9_223_372_036_854_775_808.0),
        ] {
            for value in [
                SqliteValue::from(text),
                SqliteValue::Blob(Arc::from(text.as_bytes())),
            ] {
                assert!(!value.is_integer_numeric_type(), "{text}");
                assert_eq!(
                    value.sql_add(&SqliteValue::Integer(0)).as_float(),
                    Some(expected),
                );
                assert_eq!(
                    value.sql_sub(&SqliteValue::Integer(0)).as_float(),
                    Some(expected),
                );
                assert_eq!(
                    value.sql_mul(&SqliteValue::Integer(1)).as_float(),
                    Some(expected),
                );
            }
        }
        assert_eq!(
            SqliteValue::from("9007199254740993")
                .sql_add(&SqliteValue::Integer(0))
                .as_integer(),
            Some(9_007_199_254_740_993),
        );
        assert_eq!(
            SqliteValue::from("123e-5")
                .sql_add(&SqliteValue::Integer(0))
                .as_float(),
            Some(0.00123),
        );
    }

    #[test]
    fn numbers_end_at_the_first_nul_bd_x7ysp() {
        // Answers of SQLite 3.54.1 (hunt/t196/nul_aff.sql, nul_pin.sql).
        // SqliteValue's == compares 7 and 7.0 equal, so the storage class is
        // checked too.
        fn check(actual: &SqliteValue, expected: &SqliteValue) {
            assert!(
                actual.storage_class() == expected.storage_class() && actual == expected,
                "got {actual:?}, want {expected:?}"
            );
        }
        let text = |s: &str| SqliteValue::from(s);
        let int = SqliteValue::Integer;
        let real = SqliteValue::Float;
        let affinity = |s: &str, a: TypeAffinity| text(s).apply_affinity(a);
        check(&affinity("7\0", TypeAffinity::Integer), &int(7));
        check(&affinity("7\x001", TypeAffinity::Integer), &int(7));
        check(&affinity(" 8 \0", TypeAffinity::Numeric), &int(8));
        check(&affinity("1e2\0", TypeAffinity::Numeric), &int(100));
        check(&affinity("1.0\0", TypeAffinity::Numeric), &int(1));
        check(&affinity("-0\0", TypeAffinity::Integer), &int(0));
        check(&affinity("7\0", TypeAffinity::Real), &real(7.0));
        check(&affinity("7.5\0z", TypeAffinity::Real), &real(7.5));
        // After a NUL the integer is no longer exact: the double decides.
        check(
            &affinity("9007199254740993\0", TypeAffinity::Numeric),
            &int(9_007_199_254_740_992),
        );
        check(
            &affinity("9223372036854775807\0", TypeAffinity::Integer),
            &real(9_223_372_036_854_775_808.0),
        );
        // Without a NUL the exact integer stands.
        check(
            &affinity("9007199254740993", TypeAffinity::Numeric),
            &int(9_007_199_254_740_993),
        );
        check(
            &affinity("9223372036854775807", TypeAffinity::Integer),
            &int(i64::MAX),
        );
        // Not a number before the NUL: the text stays.
        check(&affinity("7abc\0", TypeAffinity::Integer), &text("7abc\0"));
        check(&affinity("\x007", TypeAffinity::Integer), &text("\x007"));
        let strict_int = text("7\0").validate_strict(StrictColumnType::Integer);
        check(&strict_int.expect("STRICT INTEGER takes '7\\0'"), &int(7));
        let strict_real = text("7.5\0").validate_strict(StrictColumnType::Real);
        check(
            &strict_real.expect("STRICT REAL takes '7.5\\0'"),
            &real(7.5),
        );
        assert!(
            text("7abc\0")
                .validate_strict(StrictColumnType::Integer)
                .is_err()
        );

        // Arithmetic types a whole number before a NUL REAL.
        let zero = int(0);
        check(&text("7\0").sql_add(&zero), &real(7.0));
        check(&text("7 \0").sql_add(&zero), &real(7.0));
        check(&text("7\x001").sql_mul(&int(2)), &real(14.0));
        let blob = SqliteValue::Blob(Arc::from(b"7\0".as_slice()));
        check(&blob.sql_add(&zero), &real(7.0));
        // A malformed number, a leading NUL and no NUL stay INTEGER.
        check(&text("7abc\0").sql_add(&zero), &int(7));
        check(&text("\x007").sql_add(&zero), &int(0));
        check(&text("7").sql_add(&zero), &int(7));
    }

    #[test]
    fn numeric_whitespace_matches_sqlite_not_unicode_whitespace() {
        let vertical_tab = SqliteValue::from("\x0b42\x0b");
        assert_eq!(vertical_tab.to_integer(), 42);
        assert_eq!(vertical_tab.to_float(), 42.0);
        assert_eq!(vertical_tab.to_sum_numeric_value().as_integer(), Some(42));
        assert_eq!(
            vertical_tab
                .clone()
                .apply_affinity(TypeAffinity::Numeric)
                .as_integer(),
            Some(42),
        );
        assert!(vertical_tab.is_integer_numeric_type());
        for prefix in ["\u{00a0}", "\u{2003}"] {
            let value = SqliteValue::from(format!("{prefix}1.5"));
            assert!(!value.is_integer_numeric_type());
            assert_eq!(
                value.sql_add(&SqliteValue::Integer(0)).as_integer(),
                Some(0)
            );
            assert_eq!(value.to_float(), 0.0);
        }
    }
}
