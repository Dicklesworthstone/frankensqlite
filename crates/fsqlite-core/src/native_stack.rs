//! How much native stack the running thread has left, and a stack reserve
//! built on that answer (GH#414, GH#507).
//!
//! The engine asks this in two places. [`maybe_grow`] runs a statement, or
//! one level of a view expansion, on a fresh heap-allocated stack segment once
//! the running stack is down to a red zone, and the trigger admission guard
//! refuses one more recursive level when the stack cannot hold it (GH#414).
//! Both used to read the thread's stack bounds through `stacker`, which asks
//! the C library (`pthread_getattr_np`) once per thread and caches the answer.
//!
//! For the main thread of a static musl program that answer is wrong. musl
//! reports only the part of the main stack the kernel has mapped so far, a
//! few hundred KiB at most, although the kernel grows the stack on demand up
//! to the soft `RLIMIT_STACK` (8 MiB by default). glibc reads the limit instead.
//! So a musl program running the engine on its main thread saw less than the
//! 1 MiB statement red zone on every statement and moved each one to a new
//! 8 MiB segment: an `mmap`, an `mprotect` and a `munmap` per SELECT. The
//! trigger guard measured against the same too-high floor, so whether it
//! refused a nested trigger depended on how deep the stack had been when
//! `stacker` first asked.
//!
//! On Linux this module therefore finds the main thread's floor the way glibc
//! does: the top of the `[stack]` mapping in `/proc/self/maps` minus the soft
//! `RLIMIT_STACK` from `/proc/self/limits`. It also keeps the floor clear of
//! the mapping below by the kernel's stack guard gap. The two files are read
//! once per process. The floor applies whenever the running frame lies
//! between it and the top of that mapping. Anywhere else (a spawned thread, a
//! heap stack segment, another platform) the C library's answer stands, and
//! it is right there. When the limit is unlimited or `/proc` cannot be read,
//! the C library's answer stands too: on musl that switches stacks early,
//! which costs time but never overflows.

/// Bytes of native stack left below the running frame, or `None` when the
/// platform cannot say: wasm32 has no queryable stack bound, and `stacker`
/// cannot guess the bounds of every thread.
///
/// `None` means unknown, never zero.
#[cfg(not(target_arch = "wasm32"))]
#[inline]
pub fn remaining() -> Option<usize> {
    #[cfg(target_os = "linux")]
    {
        let here = frame_address();
        if let Some(floor) = linux::main_thread_floor_below(here) {
            return Some(here - floor);
        }
    }
    stacker::remaining_stack()
}

/// See the native version: wasm32 has no queryable stack bound.
#[cfg(target_arch = "wasm32")]
#[inline]
pub const fn remaining() -> Option<usize> {
    None
}

/// Run `run` on the running stack when at least `red_zone` bytes of it are
/// left, and otherwise on a fresh heap-allocated stack of `segment` bytes,
/// whose pages are committed only as they are touched.
///
/// This is `stacker::maybe_grow` with the remaining stack read through
/// [`remaining`], so a Linux main thread is measured against its real limit.
/// As in `stacker`, an unknown remaining stack moves `run` to a new segment.
#[cfg(not(target_arch = "wasm32"))]
#[inline]
pub fn maybe_grow<R>(red_zone: usize, segment: usize, run: impl FnOnce() -> R) -> R {
    if remaining().is_some_and(|left| left >= red_zone) {
        run()
    } else {
        stacker::grow(segment, run)
    }
}

/// wasm32 cannot switch stacks; there callers' own depth caps bound the
/// recursion.
#[cfg(target_arch = "wasm32")]
#[inline]
pub fn maybe_grow<R>(_red_zone: usize, _segment: usize, run: impl FnOnce() -> R) -> R {
    run()
}

/// Address of a local in the running frame: the running stack pointer, give
/// or take the frame itself.
#[cfg(target_os = "linux")]
#[inline]
fn frame_address() -> usize {
    let marker = 0_u8;
    std::hint::black_box(&raw const marker).addr()
}

#[cfg(target_os = "linux")]
mod linux {
    use std::sync::OnceLock;

    use super::MainStack;

    /// The process's main-thread stack, read once. `None` when it could not
    /// be determined or the limit is unlimited.
    static MAIN_STACK: OnceLock<Option<MainStack>> = OnceLock::new();

    /// The main thread's real stack floor, when `address` lies on that stack.
    pub(super) fn main_thread_floor_below(address: usize) -> Option<usize> {
        let stack = MAIN_STACK.get_or_init(read_main_stack).as_ref()?;
        stack.holds(address).then_some(stack.floor)
    }

    fn read_main_stack() -> Option<MainStack> {
        let maps = std::fs::read_to_string("/proc/self/maps").ok()?;
        let limits = std::fs::read_to_string("/proc/self/limits").ok()?;
        MainStack::from_proc(&maps, &limits)
    }
}

/// The address range the main thread's stack may occupy: from `floor`, the
/// lowest address the kernel will grow it to, up to `top`, the end of its
/// mapping.
#[cfg(any(target_os = "linux", test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct MainStack {
    floor: usize,
    top: usize,
}

/// Gap the kernel keeps between a growing stack and the mapping below it:
/// `stack_guard_gap`, 256 pages by default. 64 KiB is the largest page size
/// Linux uses, so this is the widest default gap.
#[cfg(any(target_os = "linux", test))]
const KERNEL_STACK_GUARD_GAP_BYTES: usize = 256 * 64 * 1024;

/// The kernel grows a stack a whole page at a time and checks the limit
/// against whole pages, so the floor is rounded up to a page. The top of the
/// stack is page-aligned, so with 4 KiB pages, or with any limit that is a
/// multiple of the page size, this is exactly the kernel's floor and exactly
/// what glibc reports. Only a limit that is not a multiple of a 64 KiB page
/// can leave the floor up to 60 KiB too low, well inside every red zone the
/// engine uses (256 KiB and more).
#[cfg(any(target_os = "linux", test))]
const FLOOR_ALIGNMENT_BYTES: usize = 4096;

#[cfg(any(target_os = "linux", test))]
impl MainStack {
    /// Work out the main stack from the text of `/proc/self/maps` and
    /// `/proc/self/limits`.
    ///
    /// The kernel lets the `[stack]` mapping grow down while the mapping,
    /// counted from its top, stays within the soft `RLIMIT_STACK`. That
    /// includes the arguments, environment and auxiliary vector at the top.
    /// So the floor is the top minus the limit, as glibc computes it for
    /// `pthread_getattr_np`. It is raised clear of the mapping below by the
    /// kernel's guard gap. `None` when there is no `[stack]` mapping, the limit
    /// is unlimited, or the numbers make no sense.
    fn from_proc(maps: &str, limits: &str) -> Option<Self> {
        let (below_end, top) = stack_mapping(maps)?;
        let limit = stack_soft_limit(limits)?;
        let by_limit = top
            .checked_sub(limit)?
            .checked_next_multiple_of(FLOOR_ALIGNMENT_BYTES)?;
        let floor = by_limit.max(below_end.saturating_add(KERNEL_STACK_GUARD_GAP_BYTES));
        (floor < top).then_some(Self { floor, top })
    }

    /// Whether `address` lies on this stack, above its floor.
    fn holds(&self, address: usize) -> bool {
        self.floor < address && address <= self.top
    }
}

/// `(end of the mapping just below, end of the [stack] mapping)` from the
/// text of `/proc/self/maps`, whose lines are sorted by address.
#[cfg(any(target_os = "linux", test))]
fn stack_mapping(maps: &str) -> Option<(usize, usize)> {
    let mut below_end = 0;
    for line in maps.lines() {
        let mut fields = line.split_whitespace();
        let Some((start, end)) = fields.next().and_then(|range| range.split_once('-')) else {
            continue;
        };
        let (Ok(start), Ok(end)) = (
            usize::from_str_radix(start, 16),
            usize::from_str_radix(end, 16),
        ) else {
            continue;
        };
        if fields.next_back() == Some("[stack]") {
            return (start < end && below_end <= start).then_some((below_end, end));
        }
        below_end = end;
    }
    None
}

/// The soft `RLIMIT_STACK` in bytes from the text of `/proc/self/limits`, or
/// `None` when it is unlimited or missing.
#[cfg(any(target_os = "linux", test))]
fn stack_soft_limit(limits: &str) -> Option<usize> {
    let fields = limits
        .lines()
        .find_map(|line| line.strip_prefix("Max stack size"))?;
    fields.split_whitespace().next()?.parse().ok()
}

#[cfg(all(test, target_pointer_width = "64"))]
mod tests {
    use super::{
        FLOOR_ALIGNMENT_BYTES, KERNEL_STACK_GUARD_GAP_BYTES, MainStack, stack_mapping,
        stack_soft_limit,
    };

    const MIB: usize = 1024 * 1024;

    /// `/proc/self/maps` of a static musl program (no shared objects), cut
    /// down: heap, an anonymous mapping, the stack and the vDSO.
    const MUSL_STATIC_MAPS: &str = "\
00400000-00401000 r--p 00000000 08:01 1234                               /usr/local/bin/app
00401000-0098c000 r-xp 00001000 08:01 1234                               /usr/local/bin/app
0098c000-00a8f000 rw-p 00000000 00:00 0                                  [heap]
7f2a1c000000-7f2a1c021000 rw-p 00000000 00:00 0
7ffd2b5e9000-7ffd2b60a000 rw-p 00000000 00:00 0                          [stack]
7ffd2b7f3000-7ffd2b7f7000 r--p 00000000 00:00 0                          [vvar]
7ffd2b7f7000-7ffd2b7f9000 r-xp 00000000 00:00 0                          [vdso]
";

    const LIMITS_8_MIB: &str = "\
Limit                     Soft Limit           Hard Limit           Units
Max cpu time              unlimited            unlimited            seconds
Max stack size            8388608              unlimited            bytes
Max core file size        0                    unlimited            bytes
";

    const LIMITS_UNLIMITED: &str = "\
Limit                     Soft Limit           Hard Limit           Units
Max stack size            unlimited            unlimited            bytes
";

    #[test]
    fn floor_is_the_stack_top_minus_the_soft_limit() {
        let top = 0x7ffd_2b60_a000;
        assert_eq!(
            stack_mapping(MUSL_STATIC_MAPS),
            Some((0x7f2a_1c02_1000, top))
        );
        assert_eq!(stack_soft_limit(LIMITS_8_MIB), Some(8 * MIB));
        let stack = MainStack::from_proc(MUSL_STATIC_MAPS, LIMITS_8_MIB).expect("main stack");
        assert_eq!(stack.top, top);
        assert_eq!(stack.floor, top - 8 * MIB);
        // The mapped part of the stack is only 132 KiB; the floor lies far
        // below it, where the kernel will grow the stack.
        assert!(stack.holds(top - 4 * MIB));
        assert!(stack.holds(top - 16));
        assert!(!stack.holds(stack.floor));
        assert!(!stack.holds(top + 1));
        assert!(!stack.holds(0x7f2a_1c00_0100), "an ordinary mapping");
    }

    #[test]
    fn an_unlimited_or_missing_limit_or_stack_leaves_the_floor_unknown() {
        assert_eq!(stack_soft_limit(LIMITS_UNLIMITED), None);
        assert_eq!(
            MainStack::from_proc(MUSL_STATIC_MAPS, LIMITS_UNLIMITED),
            None
        );
        assert_eq!(MainStack::from_proc(MUSL_STATIC_MAPS, ""), None);
        assert_eq!(MainStack::from_proc("", LIMITS_8_MIB), None);
        let no_stack: String = MUSL_STATIC_MAPS
            .lines()
            .filter(|line| !line.ends_with("[stack]"))
            .map(|line| format!("{line}\n"))
            .collect();
        assert_eq!(MainStack::from_proc(&no_stack, LIMITS_8_MIB), None);
        // A limit larger than the address of the stack's top makes no sense.
        let huge = LIMITS_8_MIB.replace("8388608 ", "18446744073709551615 ");
        assert_eq!(stack_soft_limit(&huge), Some(usize::MAX));
        assert_eq!(MainStack::from_proc(MUSL_STATIC_MAPS, &huge), None);
    }

    #[test]
    fn floor_stays_a_guard_gap_above_the_mapping_below() {
        // An anonymous mapping 20 MiB under a 64 MiB-limit stack's top: the
        // kernel stops the stack a guard gap above it, not at the limit.
        let top: usize = 0x7ffd_0000_0000;
        let below_end = top - 20 * MIB;
        let maps = format!(
            "{:x}-{below_end:x} rw-p 00000000 00:00 0\n{:x}-{top:x} rw-p 00000000 00:00 0                          [stack]\n",
            below_end - MIB,
            top - 128 * 1024,
        );
        let limits = LIMITS_8_MIB.replace("8388608 ", "67108864");
        let stack = MainStack::from_proc(&maps, &limits).expect("main stack");
        assert_eq!(stack.floor, below_end + KERNEL_STACK_GUARD_GAP_BYTES);
        assert_eq!(stack.top, top);
        // And when the gap swallows the whole range, there is no stack to use.
        let close = format!(
            "{:x}-{:x} rw-p 00000000 00:00 0\n{:x}-{top:x} rw-p 00000000 00:00 0                          [stack]\n",
            top - 4 * MIB,
            top - 2 * MIB,
            top - 128 * 1024,
        );
        assert_eq!(MainStack::from_proc(&close, &limits), None);
    }

    #[test]
    fn floor_rounds_an_odd_limit_up_to_a_whole_page() {
        let top: usize = 0x7ffd_0000_0000;
        let maps = format!(
            "{:x}-{top:x} rw-p 00000000 00:00 0                          [stack]\n",
            top - 128 * 1024
        );
        let limits = LIMITS_8_MIB.replace("8388608 ", "8388000 ");
        let stack = MainStack::from_proc(&maps, &limits).expect("main stack");
        assert_eq!(stack.floor % FLOOR_ALIGNMENT_BYTES, 0);
        assert!(stack.floor >= top - 8_388_000);
        assert!(stack.floor < top - 8_388_000 + FLOOR_ALIGNMENT_BYTES);
    }

    #[test]
    fn malformed_map_lines_are_skipped() {
        let maps = format!("garbage\n\nzz-yy rw-p 0 0 0\n{MUSL_STATIC_MAPS}");
        assert_eq!(
            stack_mapping(&maps),
            Some((0x7f2a_1c02_1000, 0x7ffd_2b60_a000))
        );
    }

    /// Off Linux the floor is never consulted, but `remaining` must still
    /// answer for a spawned thread (`stacker` reads its bounds there too), and
    /// `maybe_grow` must run its closure.
    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn a_spawned_thread_reports_its_own_stack() {
        // An 8 MiB thread that has ended leaves its stack in glibc's cache,
        // so the reuse described below happens on every run, not only when
        // the test order produces it.
        std::thread::Builder::new()
            .stack_size(8 * MIB)
            .spawn(|| ())
            .expect("spawn")
            .join()
            .expect("join");
        let (left, c_library, ran) = std::thread::Builder::new()
            .stack_size(4 * MIB)
            .spawn(|| {
                let left = super::remaining();
                let c_library = stacker::remaining_stack();
                let ran = super::maybe_grow(64 * 1024, MIB, || 7);
                (left, c_library, ran)
            })
            .expect("spawn")
            .join()
            .expect("join");
        let left = left.expect("a spawned thread's stack bounds are known");
        let c_library = c_library.expect("the C library knows a spawned thread's stack");
        // glibc may give the thread the cached stack of one that exited, up
        // to four times the size asked for: after an 8 MiB test thread ends,
        // a 4 MiB request gets its 8 MiB stack. So the bound is the request
        // up to four times it, and the answer must be the C library's own,
        // not one measured from the main thread's floor.
        assert!(
            (3 * MIB..16 * MIB).contains(&left),
            "a 4 MiB thread reported {left} bytes left"
        );
        assert!(
            left.abs_diff(c_library) < 64 * 1024,
            "a spawned thread reported {left} bytes left, the C library {c_library}"
        );
        assert_eq!(ran, 7);
    }
}
