#![no_main]

use std::num::NonZeroUsize;

use libfuzzer_sys::fuzz_target;

use xoms_core::conflation::Conflator;
use xoms_core::journal::Journal;
use xoms_core::protocol::error_frame::{parse_inbound_frame, parse_missing_product, InboundFrame};
use xoms_core::protocol::md::MarketDataMessage;

fuzz_target!(|data: &[u8]| {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };

    let _ = parse_missing_product(text);
    let _ = MarketDataMessage::from_json(text);

    if let Ok(InboundFrame::MarketData(msg)) = parse_inbound_frame(text) {
        let mut conflator = Conflator::new();
        conflator.ingest(&msg);
        let _ = conflator.drain_dirty();

        let cap = NonZeroUsize::new(4).expect("non-zero");
        let mut journal = Journal::new(cap);
        let _ = journal.ingest(&msg, msg.timestamp);
    }
});
