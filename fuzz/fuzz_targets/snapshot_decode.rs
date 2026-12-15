use afl::fuzz;

fn main() {
    loop {
        fuzz!(|data: &[u8]| {
            let _ = relia_store::decode_snapshot_bytes(data);
        });
    }
}
