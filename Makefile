.PHONY: build test lint run install uninstall

CARGO ?= cargo
SDK_DIR ?= ../local-api-sdk
export LOCAL_API_SDK_DIR := $(abspath $(SDK_DIR))

build:
	$(CARGO) build --locked --release

test:
	$(CARGO) test --locked --all-targets --all-features

lint:
	$(CARGO) fmt --check
	$(CARGO) clippy --locked --all-targets --all-features -- -D warnings

run:
	$(CARGO) run -- serve

install: build
	./scripts/install.sh target/release/local-api

uninstall:
	./scripts/uninstall.sh
