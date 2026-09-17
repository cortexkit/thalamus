use thalamus_core::d5_protocol::CapacityBody;

fn inline_wire(encoded: &str) -> String {
    format!(r#"{{"kind":"inline","bytes":"{encoded}"}}"#)
}

fn decoded_inline(wire: &str) -> CapacityBody {
    serde_json::from_str(wire).expect("valid inline capacity body")
}

fn repeated_non_ascii_case(len: usize) -> (Vec<u8>, String) {
    let pattern = [0x80, 0xff, 0xfe];
    let mut payload = Vec::with_capacity(len);
    payload.extend(pattern.into_iter().cycle().take(len));

    let mut encoded = "gP/+".repeat(len / pattern.len());
    match len % pattern.len() {
        0 => {}
        1 => encoded.push_str("gA=="),
        2 => encoded.push_str("gP8="),
        _ => unreachable!(),
    }
    (payload, encoded)
}

fn assert_wire_case(payload: &[u8], encoded: &str) {
    let wire = inline_wire(encoded);
    let body = decoded_inline(&wire);
    let CapacityBody::Inline { bytes } = &body else {
        panic!("inline wire decoded as upload")
    };
    assert_eq!(&bytes[..], payload);
    assert_eq!(serde_json::to_string(&body).unwrap(), wire);
}

#[test]
fn capacity_inline_base64_matches_exact_prechange_goldens() {
    for (payload, encoded) in [
        (&[][..], ""),
        (&[0x00][..], "AA=="),
        (&[0x00, 0xff][..], "AP8="),
        (&[0x00, 0x01, 0x02][..], "AAEC"),
        (&[0xff][..], "/w=="),
        (&[0x80, 0xff, 0xfe][..], "gP/+"),
    ] {
        assert_wire_case(payload, encoded);
    }

    for len in [65, 767, 768, 769, 1_016, 1025, 19_957, 313_237] {
        let (payload, encoded) = repeated_non_ascii_case(len);
        assert_wire_case(&payload, &encoded);
    }
}

#[test]
fn capacity_inline_rejects_strictly_invalid_base64() {
    for encoded in [
        "A",        // Length is not a multiple of four.
        "!!!!",     // Characters are outside the base64 alphabet.
        "=AAA",     // Padding cannot replace the first sextet.
        "AA=A",     // Padding is only valid at the end.
        "AB==",     // One-byte form has nonzero unused bits.
        "AAB=",     // Two-byte form has nonzero unused bits.
        "AA==AAAA", // Padding cannot appear before the final group.
    ] {
        assert!(
            serde_json::from_str::<CapacityBody>(&inline_wire(encoded)).is_err(),
            "accepted invalid base64 {encoded:?}"
        );
    }
}

#[test]
fn capacity_inline_clone_preserves_owned_bytes_storage() {
    let (_, encoded) = repeated_non_ascii_case(1025);
    let body = decoded_inline(&inline_wire(&encoded));
    let CapacityBody::Inline { bytes: original } = &body else {
        panic!("inline wire decoded as upload")
    };
    let original_pointer = original.as_ptr();

    let cloned = body.clone();
    let CapacityBody::Inline { bytes: cloned } = &cloned else {
        panic!("cloned inline body changed variant")
    };
    assert_eq!(cloned.as_ptr(), original_pointer);
    assert_eq!(cloned, original);
}
