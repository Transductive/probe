use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering},
};

const SHARDS: usize = 64;
#[repr(align(64))]
struct Shard(AtomicI64);
static LIVE_BYTES: [Shard; SHARDS] = [const { Shard(AtomicI64::new(0)) }; SHARDS];
static NEXT_SHARD: AtomicUsize = AtomicUsize::new(0);
static INSTALLED: AtomicBool = AtomicBool::new(false);

thread_local! { static THREAD_SHARD: Cell<usize> = const { Cell::new(usize::MAX) }; }

// Allocations can be freed by another thread. Signed shard totals may be
// negative individually; their sum is the live process allocation count.
fn account(delta: i64) {
    let index = THREAD_SHARD
        .try_with(|slot| {
            let index = slot.get();
            if index != usize::MAX {
                return index;
            }
            let index = NEXT_SHARD.fetch_add(1, Ordering::Relaxed) % SHARDS;
            slot.set(index);
            index
        })
        .unwrap_or(0);
    LIVE_BYTES[index].0.fetch_add(delta, Ordering::Relaxed);
}

/// Accounts for live Rust allocations made through the process allocator.
/// The executable opts in; embedding the Probe library does not install it.
pub struct TrackingAllocator;

impl TrackingAllocator {
    /// Mark allocator tracking available after installing this type as the process allocator.
    pub fn mark_installed() {
        INSTALLED.store(true, Ordering::Relaxed);
    }
}

pub(super) fn live_bytes() -> Option<u64> {
    INSTALLED.load(Ordering::Relaxed).then(|| {
        LIVE_BYTES
            .iter()
            .map(|shard| i128::from(shard.0.load(Ordering::Relaxed)))
            .sum::<i128>()
            .clamp(0, i128::from(u64::MAX)) as u64
    })
}

unsafe impl GlobalAlloc for TrackingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            account(layout.size() as i64);
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            account(layout.size() as i64);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        account(-(layout.size() as i64));
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let ptr = unsafe { System.realloc(ptr, layout, new_size) };
        if !ptr.is_null() {
            if new_size >= layout.size() {
                account((new_size - layout.size()) as i64);
            } else {
                account(-((layout.size() - new_size) as i64));
            }
        }
        ptr
    }
}
