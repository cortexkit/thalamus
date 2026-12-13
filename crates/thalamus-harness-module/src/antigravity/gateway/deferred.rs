//! Unimplemented upstream pieces. None is reachable from the loopback transport.

fn resolve_native_route_id() {
    todo!("THALAMUS owns the native-identity forwarding")
}

#[test]
#[ignore = "native route resolution is not implemented"]
fn route_ids_match_reference_table() {
    resolve_native_route_id();
}
