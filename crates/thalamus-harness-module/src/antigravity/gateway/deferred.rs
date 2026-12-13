//! Unimplemented upstream pieces. None is reachable from the loopback transport.

fn native_request_translation() {
    todo!("THALAMUS owns the native-identity forwarding")
}

fn resolve_native_route_id() {
    todo!("THALAMUS owns the native-identity forwarding")
}

fn connect_native_upstream() {
    todo!("THALAMUS owns the native-identity forwarding")
}

#[test]
#[ignore = "native request translation is not implemented"]
fn native_request_matches_capture() {
    native_request_translation();
}

#[test]
#[ignore = "native route resolution is not implemented"]
fn route_ids_match_reference_table() {
    resolve_native_route_id();
}

#[test]
#[ignore = "native upstream connection is not implemented"]
fn native_upstream_connection_is_implemented() {
    connect_native_upstream();
}
