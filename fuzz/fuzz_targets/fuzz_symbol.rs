#![no_main]

use libfuzzer_sys::fuzz_target;

use xoms_core::caucion::CaucionSymbol;
use xoms_core::protocol::smd::SubscribeMarketData;
use xoms_core::protocol::timestamp::parse_timestamp_str;
use xoms_core::types::ParsedSymbol;

fuzz_target!(|data: &[u8]| {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };

    if let Ok(sym) = ParsedSymbol::parse(text) {
        let _ = sym.settlement();
        let _ = sym.byma_ticker();
        let _ = sym.caucion();
        let _ = sym.is_index();
        let pid = sym.to_product_id();
        if let Ok(frames) = SubscribeMarketData::for_products(vec![pid]) {
            for frame in frames {
                let _ = frame.to_json();
            }
        }
    }

    if let Ok(caucion) = CaucionSymbol::parse(text) {
        assert_eq!(
            CaucionSymbol::parse(&caucion.wire_symbol())
                .expect("canonical wire_symbol must re-parse"),
            caucion
        );
    }

    let _ = parse_timestamp_str(text);
});
