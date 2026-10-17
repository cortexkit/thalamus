//! Thread-local allocation instrumentation for synchronous transfer tests.
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
};

pub struct MeasuredAllocator;
thread_local! {
    static ENABLED: Cell<bool> = const { Cell::new(false) };
    static LARGEST: Cell<usize> = const { Cell::new(0) };
}
fn record(size: usize) {
    let _ = ENABLED.try_with(|enabled| {
        if enabled.get() {
            let _ = LARGEST.try_with(|largest| largest.set(largest.get().max(size)));
        }
    });
}
// SAFETY: All allocations and frees are delegated unchanged to System. The
// instrumentation uses const-initialized TLS cells and does not allocate.
unsafe impl GlobalAlloc for MeasuredAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        record(size);
        unsafe { System.realloc(ptr, layout, size) }
    }
}

/// Measures the largest allocation on the current thread until dropped. Tests
/// must install MeasuredAllocator as their global allocator before using it.
pub struct AllocationProbe(std::marker::PhantomData<*mut ()>);
impl AllocationProbe {
    pub fn start() -> Self {
        assert!(!ENABLED.get(), "nested allocation probe");
        LARGEST.set(0);
        ENABLED.set(true);
        Self(std::marker::PhantomData)
    }
    pub fn largest(&self) -> usize {
        LARGEST.get()
    }
}
impl Drop for AllocationProbe {
    fn drop(&mut self) {
        ENABLED.set(false);
    }
}
