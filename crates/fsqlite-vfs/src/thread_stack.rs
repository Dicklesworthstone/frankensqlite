//! Query the calling OS thread's native stack bounds `(floor, top)` without
//! `stacker`, `psm`, or any C/assembly build step (GH#547).
//!
//! `fsqlite-core` forbids `unsafe_code`; this module isolates the tiny POSIX /
//! Win32 stack-bounds query inside `fsqlite-vfs` alongside the rest of the
//! workspace's OS FFI.

/// Return `(floor, top)`, the lowest and highest usable stack addresses.
///
/// They describe the calling thread's native stack. The result is `None` when
/// the target platform does not expose thread stack bounds (`wasm32`,
/// unsupported Unix variants, or a failed OS query).
#[cfg(all(
    not(target_arch = "wasm32"),
    any(target_os = "linux", target_os = "android")
))]
#[must_use]
pub fn current_thread_stack_bounds() -> Option<(usize, usize)> {
    let mut attr = std::mem::MaybeUninit::<libc::pthread_attr_t>::uninit();
    // SAFETY: `pthread_self()` always returns the calling thread handle, and
    // `pthread_getattr_np` initializes `attr` when it returns 0.
    let init_rc = unsafe { libc::pthread_getattr_np(libc::pthread_self(), attr.as_mut_ptr()) };
    if init_rc != 0 {
        return None;
    }
    let mut stack_addr: *mut libc::c_void = std::ptr::null_mut();
    let mut stack_size: libc::size_t = 0;
    // SAFETY: `pthread_getattr_np` returned 0, so `attr` is initialized and the
    // output pointers refer to valid locals.
    let get_rc = unsafe {
        libc::pthread_attr_getstack(attr.as_ptr(), &raw mut stack_addr, &raw mut stack_size)
    };
    // SAFETY: `attr` was initialized by `pthread_getattr_np` and is destroyed once.
    unsafe {
        let _ = libc::pthread_attr_destroy(attr.as_mut_ptr());
    }
    if get_rc != 0 || stack_addr.is_null() || stack_size == 0 {
        return None;
    }
    let floor = stack_addr.addr();
    let top = floor.checked_add(stack_size)?;
    (floor < top).then_some((floor, top))
}

/// Return `(floor, top)` of the calling thread's native stack on Apple targets.
#[cfg(all(not(target_arch = "wasm32"), target_vendor = "apple"))]
#[must_use]
pub fn current_thread_stack_bounds() -> Option<(usize, usize)> {
    // SAFETY: `pthread_self()` returns the calling thread handle; Apple's
    // `pthread_get_stack{addr,size}_np` are read-only queries on that handle.
    let (top, size) = unsafe {
        let this = libc::pthread_self();
        let top = libc::pthread_get_stackaddr_np(this).addr();
        let size = libc::pthread_get_stacksize_np(this);
        (top, size)
    };
    if top == 0 || size == 0 {
        return None;
    }
    let floor = top.checked_sub(size)?;
    (floor < top).then_some((floor, top))
}

/// Return `(floor, top)` of the calling thread's native stack on Windows.
#[cfg(all(not(target_arch = "wasm32"), target_os = "windows"))]
#[must_use]
pub fn current_thread_stack_bounds() -> Option<(usize, usize)> {
    let mut low: usize = 0;
    let mut high: usize = 0;
    // SAFETY: `GetCurrentThreadStackLimits` writes the calling thread's
    // stack limits into two valid mutable `usize` (`PULONG_PTR`) pointers.
    unsafe {
        windows_sys::Win32::System::Threading::GetCurrentThreadStackLimits(
            &raw mut low,
            &raw mut high,
        );
    }
    (low != 0 && low < high).then_some((low, high))
}

/// Targets without a thread-stack bounds query return `None` ("unknown").
#[cfg(any(
    target_arch = "wasm32",
    not(any(
        target_os = "linux",
        target_os = "android",
        target_vendor = "apple",
        target_os = "windows"
    ))
))]
#[must_use]
pub const fn current_thread_stack_bounds() -> Option<(usize, usize)> {
    None
}
