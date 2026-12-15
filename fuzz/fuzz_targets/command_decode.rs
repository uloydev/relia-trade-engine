use afl::fuzz;
use relia_store::{LogCommand, LogPayload};

fn main() {
    loop {
        fuzz!(|data: &[u8]| {
            if let Ok(record) = LogCommand::decode(data) {
                let _ = record.v;
                let _ = record.ts_micros;
                let _ = record.term;
                let _ = record.command.command_id.len();
            }
            if let Ok(payload) = LogPayload::decode(data) {
                match payload {
                    LogPayload::V1(record) => {
                        let _ = record.command.command_id.len();
                    }
                    LogPayload::V2(batch) => {
                        let _ = batch.v;
                        for item in batch.items {
                            let _ = item.ts_micros;
                            let _ = item.command.command_id.len();
                        }
                    }
                }
            }
        });
    }
}
