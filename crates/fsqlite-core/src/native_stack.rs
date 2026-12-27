//! How much native stack the running thread has left (GH#414, GH#507, GH#547).
//!
//! This module measures remaining native stack without `stacker`, `psm`, or any
//! C/assembly build step, while keeping `fsqlite-core` `#![forbid(unsafe_code)]`:
//!
//! - On Linux main threads with a finite soft `RLIMIT_STACK`, the floor is computed
//!   from the top of the `[stack]` mapping in `/proc/self/maps` minus the soft limit
//!   from `/proc/self/limits`, kept clear of the mapping below by the kernel's stack
//!   guard gap (`256 * 64 KiB`). That works identically on both glibc and static musl
//!   binaries (GH#507).
//! - On spawned threads (all Unix/Windows platforms) and Linux main threads with an
//!   unlimited soft `RLIMIT_STACK`, each thread queries its exact OS stack bounds once
//!   via [`fsqlite_vfs::thread_stack::current_thread_stack_bounds`] and caches the
//!   `(floor, top)` pair in a `thread_local!` slot, so subsequent probes are an O(1)
//!   address subtraction with zero syscalls and are never confused by merged anonymous
//!   VMAs in `/proc/self/maps`.
//! - On `wasm32` or platforms that cannot report thread stack bounds, [`remaining`]
//!   returns `None` ("unknown, never zero"), letting explicit depth caps stand alone.
//!
//! Deep SQL queries no longer grow the native stack via `stacker`/`psm`; instead,
//! AST cloning/equality/drop, view/CTE resolution, and nested query evaluation run
//! over bounded explicit heap stacks and iterative loops.

/// Bytes of native stack left below the running frame, or `None` when the
/// platform cannot report thread stack bounds (`wasm32` or unsupported targets).
///
/// `None` means unknown, never zero.
#[cfg(not(target_arch = "wasm32"))]
#[inline]
pub fn remaining() -> Option<usize> {
    let here = frame_address();
    let floor = stack_floor_below(here)?;
    here.checked_sub(floor)
}

/// See the native version: `wasm32` has no queryable thread stack bound, so
/// explicit depth caps bound execution instead.
#[cfg(target_arch = "wasm32")]
#[inline]
pub const fn remaining() -> Option<usize> {
    None
}

/// Address of a local in the running frame: the running stack pointer, give
/// or take the frame itself.
#[cfg(not(target_arch = "wasm32"))]
#[inline]
fn frame_address() -> usize {
    let marker = 0_u8;
    std::hint::black_box(&raw const marker).addr()
}

/// The address range a thread stack may occupy: from `floor` (lowest valid
/// address) up to `top` (end of its stack).
#[cfg(any(not(target_arch = "wasm32"), test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct StackRange {
    floor: usize,
    top: usize,
}

#[cfg(any(not(target_arch = "wasm32"), test))]
impl StackRange {
    fn holds(self, address: usize) -> bool {
        self.floor < address && address <= self.top
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn stack_floor_below(address: usize) -> Option<usize> {
    #[cfg(target_os = "linux")]
    {
        if let Some(floor) = linux::main_thread_floor_below(address) {
            return Some(floor);
        }
    }
    thread_stack::floor_below(address)
}

#[cfg(not(target_arch = "wasm32"))]
mod thread_stack {
    use std::cell::Cell;

    use super::StackRange;

    thread_local! {
        /// Cached OS-reported stack bounds for the current thread.
        static THREAD_STACK: Cell<Option<StackRange>> = const { Cell::new(None) };
    }

    pub(super) fn floor_below(address: usize) -> Option<usize> {
        THREAD_STACK.with(|slot| {
            if let Some(range) = slot.get()
                && range.holds(address)
            {
                return Some(range.floor);
            }
            let (floor, top) = fsqlite_vfs::thread_stack::current_thread_stack_bounds()?;
            let range = StackRange { floor, top };
            if !range.holds(address) {
                return None;
            }
            slot.set(Some(range));
            Some(range.floor)
        })
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use std::sync::OnceLock;

    use super::MainStack;

    /// The process's main-thread stack, read once. `None` when it could not
    /// be determined or the limit is unlimited.
    static MAIN_STACK: OnceLock<Option<MainStack>> = OnceLock::new();

    /// The main thread's stack floor if `address` lies on it, else `None`.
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
Max cpu time              unlimited            unlimited            seconds
Max stack size            unlimited            unlimited            bytes
Max core file size        0                    unlimited            bytes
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

    /// A spawned thread reports its own OS-reported stack bounds without
    /// `stacker` or `psm`.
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
        // glibc may give the thread the cached stack of one that exited, up
        // to four times the size asked for: after an 8 MiB test thread ends,
        // a 4 MiB request gets its 8 MiB stack. That is also what the main
        // thread's usual limit would give, so the 64 MiB thread is the one
        // that shows the answer to be its own (bd-1vaon).
        for asked in [4 * MIB, 64 * MIB] {
            let left = std::thread::Builder::new()
                .stack_size(asked)
                .spawn(super::remaining)
                .expect("spawn")
                .join()
                .expect("join")
                .expect("a spawned thread's stack bounds are known");
            assert!(
                (asked - MIB..asked * 4).contains(&left),
                "a {asked}-byte thread reported {left} bytes left"
            );
        }
    }
}
