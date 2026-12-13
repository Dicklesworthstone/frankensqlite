//! Platform-agnostic sync primitives for FrankenSQLite.
//!
//! On native targets, these re-export `parking_lot` types for performance.
//! On `wasm32`, they provide wrappers around `std::sync` primitives, which
//! work correctly in the single-threaded wasm environment without requiring
//! unsafe Send/Sync impls.
//!
//! Downstream crates should import from here instead of `parking_lot`
//! directly to enable WASM compilation without `#[cfg]` at every call site.

// ---------------------------------------------------------------------------
// Native (parking_lot) — faster than std::sync on multi-core
// ---------------------------------------------------------------------------

#[cfg(not(target_arch = "wasm32"))]
pub use parking_lot::{
    Condvar, Mutex, MutexGuard, Once, RwLock, RwLockReadGuard, RwLockWriteGuard,
};

// ---------------------------------------------------------------------------
// WASM — thin wrappers around std::sync to match parking_lot's API
// ---------------------------------------------------------------------------

#[cfg(target_arch = "wasm32")]
mod wasm_sync {
    use std::ops::{Deref, DerefMut};
    use std::sync::{
        Mutex as StdMutex, MutexGuard as StdMutexGuard, Once as StdOnce, PoisonError,
        RwLock as StdRwLock, RwLockReadGuard as StdRwReadGuard,
        RwLockWriteGuard as StdRwWriteGuard,
    };

    // -- Mutex ----------------------------------------------------------------

    pub struct Mutex<T: ?Sized>(StdMutex<T>);

    impl<T> Mutex<T> {
        pub const fn new(val: T) -> Self {
            Self(StdMutex::new(val))
        }

        pub fn into_inner(self) -> T {
            self.0.into_inner().unwrap_or_else(PoisonError::into_inner)
        }
    }

    impl<T: ?Sized> Mutex<T> {
        pub fn lock(&self) -> MutexGuard<'_, T> {
            MutexGuard(self.0.lock().unwrap_or_else(PoisonError::into_inner))
        }

        pub fn try_lock(&self) -> Option<MutexGuard<'_, T>> {
            self.0.try_lock().ok().map(MutexGuard)
        }

        pub fn is_locked(&self) -> bool {
            self.0.try_lock().is_err()
        }

        pub fn get_mut(&mut self) -> &mut T {
            self.0.get_mut().unwrap_or_else(PoisonError::into_inner)
        }
    }

    impl<T: Default> Default for Mutex<T> {
        fn default() -> Self {
            Self::new(T::default())
        }
    }

    impl<T: std::fmt::Debug + ?Sized> std::fmt::Debug for Mutex<T> {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self.try_lock() {
                Some(guard) => f.debug_struct("Mutex").field("data", &&*guard).finish(),
                None => f.debug_struct("Mutex").field("data", &"<locked>").finish(),
            }
        }
    }

    pub struct MutexGuard<'a, T: ?Sized>(StdMutexGuard<'a, T>);

    impl<T: ?Sized> Deref for MutexGuard<'_, T> {
        type Target = T;
        fn deref(&self) -> &T {
            &self.0
        }
    }

    impl<T: ?Sized> DerefMut for MutexGuard<'_, T> {
        fn deref_mut(&mut self) -> &mut T {
            &mut self.0
        }
    }

    // -- RwLock ---------------------------------------------------------------

    pub struct RwLock<T: ?Sized>(StdRwLock<T>);

    impl<T> RwLock<T> {
        pub const fn new(val: T) -> Self {
            Self(StdRwLock::new(val))
        }

        pub fn into_inner(self) -> T {
            self.0.into_inner().unwrap_or_else(PoisonError::into_inner)
        }
    }

    impl<T: ?Sized> RwLock<T> {
        pub fn read(&self) -> RwLockReadGuard<'_, T> {
            RwLockReadGuard(self.0.read().unwrap_or_else(PoisonError::into_inner))
        }

        pub fn try_read(&self) -> Option<RwLockReadGuard<'_, T>> {
            self.0.try_read().ok().map(RwLockReadGuard)
        }

        pub fn write(&self) -> RwLockWriteGuard<'_, T> {
            RwLockWriteGuard(self.0.write().unwrap_or_else(PoisonError::into_inner))
        }

        pub fn try_write(&self) -> Option<RwLockWriteGuard<'_, T>> {
            self.0.try_write().ok().map(RwLockWriteGuard)
        }

        pub fn get_mut(&mut self) -> &mut T {
            self.0.get_mut().unwrap_or_else(PoisonError::into_inner)
        }
    }

    impl<T: Default> Default for RwLock<T> {
        fn default() -> Self {
            Self::new(T::default())
        }
    }

    impl<T: std::fmt::Debug + ?Sized> std::fmt::Debug for RwLock<T> {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self.try_read() {
                Some(guard) => f.debug_struct("RwLock").field("data", &&*guard).finish(),
                None => f.debug_struct("RwLock").field("data", &"<locked>").finish(),
            }
        }
    }

    pub struct RwLockReadGuard<'a, T: ?Sized>(StdRwReadGuard<'a, T>);

    impl<T: ?Sized> Deref for RwLockReadGuard<'_, T> {
        type Target = T;
        fn deref(&self) -> &T {
            &self.0
        }
    }

    pub struct RwLockWriteGuard<'a, T: ?Sized>(StdRwWriteGuard<'a, T>);

    impl<T: ?Sized> Deref for RwLockWriteGuard<'_, T> {
        type Target = T;
        fn deref(&self) -> &T {
            &self.0
        }
    }

    impl<T: ?Sized> DerefMut for RwLockWriteGuard<'_, T> {
        fn deref_mut(&mut self) -> &mut T {
            &mut self.0
        }
    }

    // -- Once -----------------------------------------------------------------

    pub struct Once(StdOnce);

    impl Once {
        pub const fn new() -> Self {
            Self(StdOnce::new())
        }

        pub fn call_once(&self, f: impl FnOnce()) {
            self.0.call_once(f);
        }

        pub fn is_completed(&self) -> bool {
            self.0.is_completed()
        }
    }

    impl Default for Once {
        fn default() -> Self {
            Self::new()
        }
    }

    // -- Condvar --------------------------------------------------------------

    pub struct Condvar(std::sync::Condvar);

    impl Condvar {
        pub const fn new() -> Self {
            Self(std::sync::Condvar::new())
        }

        pub fn notify_one(&self) {
            self.0.notify_one();
        }

        pub fn notify_all(&self) {
            self.0.notify_all();
        }

        /// Wait on the condvar. On wasm32, the underlying std::sync::Condvar
        /// works but will never actually block (single-threaded).
        /// Note: parking_lot's Condvar::wait takes `&mut MutexGuard`, so the
        /// wasm shim mirrors that signature even though it is effectively a
        /// no-op in the single-threaded runtime.
        pub fn wait<T>(&self, guard: &mut MutexGuard<'_, T>) {
            let _ = (&self.0, guard);
        }
    }

    impl Default for Condvar {
        fn default() -> Self {
            Self::new()
        }
    }

    impl std::fmt::Debug for Condvar {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Condvar")
        }
    }
}

#[cfg(target_arch = "wasm32")]
pub use wasm_sync::{Condvar, Mutex, MutexGuard, Once, RwLock, RwLockReadGuard, RwLockWriteGuard};

// ---------------------------------------------------------------------------
// Owner cells — `RefCell`-shaped state that moves between threads
// ---------------------------------------------------------------------------

/// A `RefCell`-shaped cell for state one owner uses at a time that must move
/// between threads with that owner (bd-a85uz).
///
/// A connection shares some state among its own parts through an `Arc`. A
/// `RefCell` there is never `Sync`, so the `Arc` is never `Send` and neither
/// is the connection. `OwnerCell<T>` is `Sync` whenever `T: Send`. A borrow
/// never waits: any borrow while another is live panics, as a conflicting
/// `RefCell` borrow does. Both `borrow` and `borrow_mut` are exclusive; use
/// [`SharedOwnerCell`] where shared borrows nest.
pub struct OwnerCell<T>(Mutex<T>);

impl<T> OwnerCell<T> {
    /// Create a cell holding `value`.
    pub const fn new(value: T) -> Self {
        Self(Mutex::new(value))
    }

    /// Borrow the value. Exclusive, like [`Self::borrow_mut`].
    ///
    /// # Panics
    /// Panics if the value is already borrowed.
    #[inline]
    #[track_caller]
    pub fn borrow(&self) -> MutexGuard<'_, T> {
        self.borrow_mut()
    }

    /// Borrow the value mutably.
    ///
    /// # Panics
    /// Panics if the value is already borrowed.
    #[inline]
    #[track_caller]
    pub fn borrow_mut(&self) -> MutexGuard<'_, T> {
        self.0.try_lock().expect("OwnerCell already borrowed")
    }

    /// Replace the value, returning the old one.
    ///
    /// # Panics
    /// Panics if the value is already borrowed.
    #[track_caller]
    pub fn replace(&self, value: T) -> T {
        std::mem::replace(&mut *self.borrow_mut(), value)
    }

    /// Take the value, leaving `T::default()`.
    ///
    /// # Panics
    /// Panics if the value is already borrowed.
    #[track_caller]
    pub fn take(&self) -> T
    where
        T: Default,
    {
        std::mem::take(&mut *self.borrow_mut())
    }

    /// Mutable access through a unique reference; never panics.
    pub fn get_mut(&mut self) -> &mut T {
        self.0.get_mut()
    }

    /// Consume the cell, returning the value.
    pub fn into_inner(self) -> T {
        self.0.into_inner()
    }
}

impl<T: Default> Default for OwnerCell<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

/// Clones the value, as `RefCell`'s `Clone` does; panics if it is borrowed.
impl<T: Clone> Clone for OwnerCell<T> {
    #[track_caller]
    fn clone(&self) -> Self {
        Self::new(self.borrow().clone())
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for OwnerCell<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0.try_lock() {
            Some(value) => f.debug_tuple("OwnerCell").field(&&*value).finish(),
            None => f.write_str("OwnerCell(<borrowed>)"),
        }
    }
}

/// [`OwnerCell`] whose shared borrows nest, as a `RefCell`'s do. It is `Sync`
/// only when `T: Send + Sync`. A mutable borrow while any borrow is live, or
/// a shared borrow while a mutable one is, panics.
pub struct SharedOwnerCell<T>(RwLock<T>);

impl<T> SharedOwnerCell<T> {
    /// Create a cell holding `value`.
    pub const fn new(value: T) -> Self {
        Self(RwLock::new(value))
    }

    /// Borrow the value; shared borrows may nest.
    ///
    /// # Panics
    /// Panics if the value is mutably borrowed.
    #[inline]
    #[track_caller]
    pub fn borrow(&self) -> RwLockReadGuard<'_, T> {
        self.0
            .try_read()
            .expect("SharedOwnerCell already mutably borrowed")
    }

    /// Borrow the value, or `None` while it is mutably borrowed.
    #[inline]
    pub fn try_borrow(&self) -> Option<RwLockReadGuard<'_, T>> {
        self.0.try_read()
    }

    /// Borrow the value mutably.
    ///
    /// # Panics
    /// Panics if the value is already borrowed.
    #[inline]
    #[track_caller]
    pub fn borrow_mut(&self) -> RwLockWriteGuard<'_, T> {
        self.0
            .try_write()
            .expect("SharedOwnerCell already borrowed")
    }

    /// Replace the value, returning the old one.
    ///
    /// # Panics
    /// Panics if the value is already borrowed.
    #[track_caller]
    pub fn replace(&self, value: T) -> T {
        std::mem::replace(&mut *self.borrow_mut(), value)
    }

    /// Mutable access through a unique reference; never panics.
    pub fn get_mut(&mut self) -> &mut T {
        self.0.get_mut()
    }

    /// Consume the cell, returning the value.
    pub fn into_inner(self) -> T {
        self.0.into_inner()
    }
}

impl<T: Default> Default for SharedOwnerCell<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

/// Clones the value, as `RefCell`'s `Clone` does; panics if it is mutably
/// borrowed.
impl<T: Clone> Clone for SharedOwnerCell<T> {
    #[track_caller]
    fn clone(&self) -> Self {
        Self::new(self.borrow().clone())
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for SharedOwnerCell<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0.try_read() {
            Some(value) => f.debug_tuple("SharedOwnerCell").field(&&*value).finish(),
            None => f.write_str("SharedOwnerCell(<borrowed>)"),
        }
    }
}

// ---------------------------------------------------------------------------
// Time polyfill — Instant / SystemTime / Duration
// ---------------------------------------------------------------------------

#[cfg(not(target_arch = "wasm32"))]
pub use std::time::{Duration, Instant, SystemTime};

#[cfg(target_arch = "wasm32")]
pub use std::time::Duration;

#[cfg(target_arch = "wasm32")]
pub use web_time::{Instant, SystemTime};

// ---------------------------------------------------------------------------
// Thread ID polyfill
// ---------------------------------------------------------------------------

#[cfg(not(target_arch = "wasm32"))]
pub fn current_thread_id() -> u64 {
    // ThreadId doesn't expose a numeric value on stable Rust, so we
    // use the Debug format to extract a deterministic integer. This is
    // only used for diagnostics/tracing, never for correctness.
    let id = std::thread::current().id();
    let s = format!("{id:?}");
    s.trim_start_matches("ThreadId(")
        .trim_end_matches(')')
        .parse::<u64>()
        .unwrap_or(0)
}

#[cfg(target_arch = "wasm32")]
pub fn current_thread_id() -> u64 {
    0 // Single-threaded on wasm32, always "thread 0".
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mutex_lock_unlock() {
        let m = Mutex::new(42);
        {
            let mut g = m.lock();
            assert_eq!(*g, 42);
            *g = 99;
        }
        assert_eq!(*m.lock(), 99);
    }

    #[test]
    fn mutex_try_lock_when_unlocked() {
        let m = Mutex::new(1);
        assert!(m.try_lock().is_some());
    }

    #[test]
    fn rwlock_read_write() {
        let rw = RwLock::new(String::from("hello"));
        {
            let r = rw.read();
            assert_eq!(&*r, "hello");
        }
        {
            let mut w = rw.write();
            w.push_str(" world");
        }
        assert_eq!(&*rw.read(), "hello world");
    }

    #[test]
    fn once_calls_once() {
        let once = Once::new();
        let mut count = 0;
        once.call_once(|| count += 1);
        once.call_once(|| count += 1);
        assert_eq!(count, 1);
    }

    #[test]
    fn thread_id_returns_value() {
        let id = current_thread_id();
        // On native: non-zero thread ID; on wasm: 0
        let _ = id;
    }

    #[test]
    fn mutex_default() {
        let m: Mutex<i32> = Mutex::default();
        assert_eq!(*m.lock(), 0);
    }

    #[test]
    fn mutex_into_inner() {
        let m = Mutex::new(vec![1, 2, 3]);
        let v = m.into_inner();
        assert_eq!(v, vec![1, 2, 3]);
    }

    #[test]
    fn condvar_notify_noop() {
        let cv = Condvar::new();
        cv.notify_one();
        cv.notify_all();
    }

    #[test]
    fn rwlock_into_inner() {
        let rw = RwLock::new(42);
        assert_eq!(rw.into_inner(), 42);
    }

    fn assert_send_sync<T: Send + Sync>() {}

    #[test]
    fn owner_cells_move_between_threads_and_refuse_conflicting_borrows() {
        // `Cell` is `Send` but not `Sync`: an `OwnerCell` of it is still
        // `Sync`, a `SharedOwnerCell` of a `Sync` value is too.
        assert_send_sync::<OwnerCell<std::cell::Cell<u32>>>();
        assert_send_sync::<SharedOwnerCell<Vec<u32>>>();

        let owned = std::sync::Arc::new(OwnerCell::new(vec![1_u32]));
        let moved = std::sync::Arc::clone(&owned);
        std::thread::spawn(move || moved.borrow_mut().push(2))
            .join()
            .unwrap();
        assert_eq!(*owned.borrow(), vec![1, 2]);
        assert_eq!(owned.replace(vec![7]), vec![1, 2]);

        // Every borrow is exclusive: a second one panics, as RefCell's
        // conflicting borrow does, instead of waiting.
        let held = owned.borrow();
        let second = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            drop(owned.borrow());
        }));
        assert!(second.is_err(), "a second OwnerCell borrow must panic");
        drop(held);
        assert_eq!(owned.take(), vec![7]);
        assert!(owned.borrow().is_empty());

        // Shared borrows nest; a mutable one alongside either kind panics.
        let shared = SharedOwnerCell::new(5_u32);
        {
            let first = shared.borrow();
            let nested = shared.borrow();
            assert_eq!(*first + *nested, 10);
            let mutable = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                drop(shared.borrow_mut());
            }));
            assert!(
                mutable.is_err(),
                "borrow_mut under a shared borrow must panic"
            );
        }
        *shared.borrow_mut() = 6;
        {
            let writer = shared.borrow_mut();
            let reader = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                drop(shared.borrow());
            }));
            assert!(reader.is_err(), "borrow under a mutable borrow must panic");
            drop(writer);
        }
        assert_eq!(shared.into_inner(), 6);
    }

    #[cfg(target_arch = "wasm32")]
    #[test]
    fn once_is_completed() {
        let once = Once::new();
        assert!(!once.is_completed());
        once.call_once(|| {});
        assert!(once.is_completed());
    }
}
