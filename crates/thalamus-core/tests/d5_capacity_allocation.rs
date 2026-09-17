use std::alloc::{GlobalAlloc, Layout, System};
use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use thalamus_core::d5_protocol::{CapacityBody, LineageRequest, WireBytes};

struct TrackingAllocator;

static TRACKING: AtomicBool = AtomicBool::new(false);
static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);
static ALLOCATED_BYTES: AtomicUsize = AtomicUsize::new(0);

#[global_allocator]
static ALLOCATOR: TrackingAllocator = TrackingAllocator;

unsafe impl GlobalAlloc for TrackingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc(layout) };
        record_allocation(pointer, layout.size());
        pointer
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc_zeroed(layout) };
        record_allocation(pointer, layout.size());
        pointer
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) };
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let pointer = unsafe { System.realloc(pointer, layout, new_size) };
        record_allocation(pointer, new_size);
        pointer
    }
}

fn record_allocation(pointer: *mut u8, bytes: usize) {
    if !pointer.is_null() && TRACKING.load(Ordering::Relaxed) {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        ALLOCATED_BYTES.fetch_add(bytes, Ordering::Relaxed);
    }
}

#[derive(Clone, Copy, Debug)]
struct AllocationStats {
    allocations: usize,
    allocated_bytes: usize,
}

fn measure<T>(operation: impl FnOnce() -> T) -> (T, AllocationStats) {
    assert!(!TRACKING.swap(true, Ordering::SeqCst));
    ALLOCATIONS.store(0, Ordering::SeqCst);
    ALLOCATED_BYTES.store(0, Ordering::SeqCst);
    let value = operation();
    TRACKING.store(false, Ordering::SeqCst);
    let stats = AllocationStats {
        allocations: ALLOCATIONS.load(Ordering::SeqCst),
        allocated_bytes: ALLOCATED_BYTES.load(Ordering::SeqCst),
    };
    (value, stats)
}

#[derive(Default)]
struct CountingWriter {
    bytes: usize,
}

impl Write for CountingWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(bytes.len())
            .ok_or_else(|| io::Error::other("serialized length overflow"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn encoded_repeated_payload(len: usize) -> String {
    let mut encoded = "gP/+".repeat(len / 3);
    match len % 3 {
        0 => {}
        1 => encoded.push_str("gA=="),
        2 => encoded.push_str("gP8="),
        _ => unreachable!(),
    }
    encoded
}

fn fixture_request_with_payload(len: usize) -> LineageRequest {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../docs/contracts/d5-preservation/55f7a8771/capacity-estimate-vectors-v1.json"
    ))
    .unwrap();
    let case = fixture["capacity_check_vectors"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["id"] == "C01_inline_checked_fits")
        .unwrap();
    let request_bytes: WireBytes =
        serde_json::from_value(case["request_bytes_base64"].clone()).unwrap();
    let mut envelope: LineageRequest = serde_json::from_slice(&request_bytes.0).unwrap();
    let body_wire = format!(
        r#"{{"kind":"inline","bytes":"{}"}}"#,
        encoded_repeated_payload(len)
    );
    let body: CapacityBody = serde_json::from_str(&body_wire).unwrap();
    let LineageRequest::CapacityCheck { request } = &mut envelope else {
        panic!("capacity fixture did not contain capacity.check")
    };
    request.body = body;
    envelope
}

#[test]
fn capacity_inline_counting_writer_has_no_payload_proportional_allocation() {
    for payload_bytes in [1_016, 19_957, 313_237, 1_048_576] {
        let request = fixture_request_with_payload(payload_bytes);
        let (counted_bytes, counting_stats) = measure(|| {
            let mut writer = CountingWriter::default();
            serde_json::to_writer(&mut writer, &request).unwrap();
            writer.bytes
        });
        assert_eq!(counting_stats.allocations, 0, "payload {payload_bytes}");
        assert_eq!(counting_stats.allocated_bytes, 0, "payload {payload_bytes}");

        let (json, materialized_stats) = measure(|| serde_json::to_vec(&request).unwrap());
        assert_eq!(json.len(), counted_bytes, "payload {payload_bytes}");
        assert!(
            materialized_stats.allocations > 0,
            "payload {payload_bytes}"
        );
        assert!(
            materialized_stats.allocated_bytes >= json.len(),
            "payload {payload_bytes}"
        );
        eprintln!(
            "payload={payload_bytes} counting={counting_stats:?} materialized={materialized_stats:?} json_bytes={}",
            json.len()
        );
    }
}
