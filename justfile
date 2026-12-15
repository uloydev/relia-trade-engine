default: ci

fmt:
	cargo fmt --all

fmt-check:
	cargo fmt --all -- --check

invariants:
	./scripts/check-invariants.sh
	./scripts/check-ui-copy.py

lint:
	cargo clippy --workspace --all-targets -- -D warnings

test:
	cargo test --workspace --all-targets

build:
	cargo build --workspace

ci: invariants fmt-check lint test

deny:
	cargo deny check

bench:
	cargo bench --workspace

clean:
	cargo clean
