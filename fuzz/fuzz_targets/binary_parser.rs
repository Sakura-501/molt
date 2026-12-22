#![no_main]

use libfuzzer_sys::fuzz_target;
use molt_protocol::binary::BinaryParser;

fuzz_target!(|data: &[u8]| {
    let mut parser = BinaryParser::new();
    parser.feed(data);
    for _ in 0..10_000 {
        match parser.next_request() {
            Ok(Some(_)) => {}
            Ok(None) => break,
            Err(_) => break,
        }
    }
});
