//! Structured `check` / `compile` / `test` diagnostics for coding agents (`LAB-379`).
//!
//! Normalizes compiler, typechecker, linter, and test-runner output across
//! Rust, TypeScript, Python, and Go into compact, deduplicated, token-budgeted
//! records partitioned by stage (`Check` -> `Compile` -> `Test`).

#![cfg_attr(not(test), forbid(unsafe_code))]

pub mod cli;
pub mod model;
pub mod parsers;
pub mod runner;

#[cfg(test)]
pub(crate) mod test_alloc {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::Mutex;

    struct CountingSystemAlloc;

    static TRACKED_THREAD: AtomicU64 = AtomicU64::new(0);
    static TRACKED_ALLOCS: AtomicUsize = AtomicUsize::new(0);
    static NEXT_TID: AtomicU64 = AtomicU64::new(1);
    static TRACK_LOCK: Mutex<()> = Mutex::new(());

    thread_local! {
        static MY_TID: u64 = NEXT_TID.fetch_add(1, Ordering::Relaxed);
    }

    fn current_tid_if_initialized() -> u64 {
        MY_TID.try_with(|id| *id).unwrap_or(0)
    }

    unsafe impl GlobalAlloc for CountingSystemAlloc {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let tracked = TRACKED_THREAD.load(Ordering::Relaxed);
            if tracked != 0 && current_tid_if_initialized() == tracked {
                TRACKED_ALLOCS.fetch_add(1, Ordering::Relaxed);
            }
            System.alloc(layout)
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            System.dealloc(ptr, layout)
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            let tracked = TRACKED_THREAD.load(Ordering::Relaxed);
            if tracked != 0 && current_tid_if_initialized() == tracked {
                TRACKED_ALLOCS.fetch_add(1, Ordering::Relaxed);
            }
            System.realloc(ptr, layout, new_size)
        }
    }

    #[global_allocator]
    static GLOBAL: CountingSystemAlloc = CountingSystemAlloc;

    struct ResetGuard;
    impl Drop for ResetGuard {
        fn drop(&mut self) {
            TRACKED_THREAD.store(0, Ordering::SeqCst);
        }
    }

    pub(crate) fn count_thread_allocs<R>(f: impl FnOnce() -> R) -> (R, usize) {
        let _lock = TRACK_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let tid = MY_TID.with(|id| *id);
        TRACKED_ALLOCS.store(0, Ordering::SeqCst);
        TRACKED_THREAD.store(tid, Ordering::SeqCst);
        let _reset = ResetGuard;
        let out = f();
        TRACKED_THREAD.store(0, Ordering::SeqCst);
        let allocs = TRACKED_ALLOCS.load(Ordering::SeqCst);
        (out, allocs)
    }
}
