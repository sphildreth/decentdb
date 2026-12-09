//! Allocation-count evidence for the identity projection `RowView` path.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use decentdb::{Db, DbConfig};

struct CountingAllocator;
static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

#[test]
fn identity_projection_allocates_no_more_than_reordered_copy() {
    let db = Db::open_or_create(":memory:", DbConfig::default()).unwrap();
    db.execute("CREATE TABLE t (id INT64 PRIMARY KEY, name TEXT, score FLOAT64)")
        .unwrap();
    let mut seed = String::from("BEGIN;");
    for id in 1..=2_000 {
        seed.push_str(&format!("INSERT INTO t VALUES ({id}, 'u{id}', {id}.5);"));
    }
    seed.push_str("COMMIT;");
    db.execute_batch(&seed).unwrap();

    // Warm parser/plan/row caches outside the measured window.
    let _ = db.execute("SELECT * FROM t").unwrap();
    let _ = db.execute("SELECT score, id, name FROM t").unwrap();

    ALLOCATIONS.store(0, Ordering::SeqCst);
    let identity = db.execute("SELECT * FROM t").unwrap();
    let identity_allocations = ALLOCATIONS.load(Ordering::SeqCst);

    ALLOCATIONS.store(0, Ordering::SeqCst);
    let reordered = db.execute("SELECT score, id, name FROM t").unwrap();
    let reordered_allocations = ALLOCATIONS.load(Ordering::SeqCst);

    assert_eq!(identity.rows().len(), 2_000);
    assert_eq!(reordered.rows().len(), 2_000);
    println!(
        "row-view allocations: identity={identity_allocations} reordered={reordered_allocations}"
    );
    assert!(
        identity_allocations <= reordered_allocations,
        "identity projection must not allocate more than the copy path ({identity_allocations} > {reordered_allocations})"
    );
}
