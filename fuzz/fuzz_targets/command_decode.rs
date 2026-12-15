use afl::fuzz;
use relia_store::LogCommand;

fn main() {
    loop {
        fuzz!(|data: &[u8]| {
            if let Ok(record) = LogCommand::decode(data) {
                let _ = record.v;
                let _ = record.ts_micros;
                let _ = record.term;
                let _ = record.command.command_id.len();
            }
        });
    }
}
