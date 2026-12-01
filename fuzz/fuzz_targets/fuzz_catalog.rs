#![no_main]

use libfuzzer_sys::fuzz_target;

use xoms_core::rest::InstrumentCatalog;

fuzz_target!(|data: &[u8]| {
    if let Ok(catalog) = InstrumentCatalog::parse_json_bytes(data) {
        let json = catalog.to_json().expect("parsed catalog must serialize");
        let reloaded =
            InstrumentCatalog::parse_json_str(&json).expect("serialized catalog must re-parse");
        assert_eq!(catalog.instruments(), reloaded.instruments());
    }
});
