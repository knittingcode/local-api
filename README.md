# Local API

Local API exposes local application capabilities through a per-user HTTP gateway and independently installed, out-of-process plugins.

- [Engine architecture](docs/architecture.md)
- [Lifecycle sequence diagrams](docs/sequences.md)
- [v0.1 implementation decisions](docs/v0.1.md)
- [Implementation roadmap](docs/roadmap.md)
- [Plugin protocol and SDK](https://github.com/knittingcode/local-api-sdk)
- [Thunderbird integration](https://github.com/knittingcode/local-api-plugin-thunderbird)

## Build and run on Linux

Local API requires Rust, Python 3 for the packaged example and integration
tests, and a user session with an absolute `XDG_RUNTIME_DIR`. The user installer
also requires systemd, curl, and Python 3.

```sh
make build
make run
```

The foreground server binds `127.0.0.1:8765`. Override the port with
`LOCAL_API_PORT` or `local-api serve --port PORT`. Set
`LOCAL_API_TIMEOUT_MS` to change the default five-second request budget.

```sh
make install
local-api status
local-api doctor
local-api plugins list
make uninstall
```

The installer uses `${XDG_BIN_HOME:-$HOME/.local/bin}` and the systemd user
manager. Add the executable directory to your PATH if needed. Set service
variables in `${XDG_CONFIG_HOME:-$HOME/.config}/local-api/service.env` with
mode 0600, then restart with `systemctl --user restart local-api.service`.
Use `journalctl --user -u local-api.service` for JSON lifecycle logs.
Uninstallation removes the executable and user service. It preserves
credentials, approvals, and staged bundles.

## Approve the SDK example

Check out the independent SDK beside this repository. The build destination
must be new. Review the bundle and its requested permissions before approving
it. Pass the same bundle and flags after the engine path to
`scripts/install.sh` to register it during user installation.

```sh
example_dir=$(mktemp -d)
python3 ../local-api-sdk/examples/example/build.py "$example_dir/bundle"
local-api plugins install "$example_dir/bundle" --alias \
  --scope example.read --scope example.events
local-api plugins inspect example
local-api plugins disable example
local-api plugins enable example
```

The running engine picks up installs and enable or disable changes without
a restart. CLI status queries refresh the registry before reporting it, so
`plugins inspect` and `plugins list` can show a newly installed plugin while
its worker is still starting. HTTP discovery also refreshes on the engine's
one-second polling interval. Routes become available after the worker
registers. If the restart circuit opens, disable the plugin and inspect it
to confirm it is disabled, then enable it again.

The engine stores approvals in the Local API XDG config directory and copies
approved bundles into the Local API XDG data directory. You can remove the
source bundle after installation. Use the same `XDG_CONFIG_HOME`,
`XDG_DATA_HOME`, and `XDG_RUNTIME_DIR` for the CLI and systemd service.
The server starts and reports readiness with an empty registry.

## HTTP and SSE

Use native HTTP clients against the literal loopback authority. The read token
allows GET operations and subscriptions to approved topics. The write token
also allows approved mutation operations. The canonical plugin mount is
`/api/v1/plugins/example`. The explicitly approved alias `/example` uses the
same route contract and permissions.

The examples stream the bearer header into curl through standard input so the
token stays out of command arguments. Start the event request in a separate
terminal and send a hello request to see a greeting event.

```sh
curl --noproxy '*' http://127.0.0.1:8765/health

auth_api() {
  token_file="${XDG_CONFIG_HOME:-$HOME/.config}/local-api/read.token"
  printf 'Authorization: Bearer %s\n' "$(cat "$token_file")" |
    curl --noproxy '*' --header @- "$@"
}
auth_api http://127.0.0.1:8765/api/v1/system/status
auth_api http://127.0.0.1:8765/api/v1/plugins
auth_api http://127.0.0.1:8765/api/v1/plugins/example/hello
auth_api http://127.0.0.1:8765/example/status
auth_api http://127.0.0.1:8765/example/echo/test
auth_api -N 'http://127.0.0.1:8765/api/v1/events?topic=example%2Fgreeting.sent.v1'
```

## Verification

Run `make lint`, `make test`, and `make build`. Set `SDK_DIR` if the SDK
checkout is elsewhere. The integration test builds and launches the SDK
example and uses real loopback HTTP connections. It also launches a separate
scripted wire peer for invalid replies, cancellation, and admission failures.
Run the SDK suite with `python3 -m unittest discover -v` in the SDK checkout
with `jsonschema` installed. Engine CI runs formatting, Clippy, locked tests
and a locked release build. It checks out the public SDK at a pinned commit
and compares the versioned manifest schemas.

## Releases and security

Engine 0.1.0 uses plugin wire 1.0. Review the engine and SDK integration before
updating the SDK pin. Build from the reviewed engine commit with `make build`
and check `target/release/local-api --version`. Release approval and publishing
are manual. Engine, SDK and plugin versions advance independently.

HTTP binds to loopback. Keep the read and write bearer credentials in their
private XDG files. Plugin approval grants specific capabilities, and the engine
validates requests, responses and events against the approved contract. See
[Security](SECURITY.md) and [Contributing](CONTRIBUTING.md).

Copy [the example service settings](examples/service.env) to the XDG config
path above to customize a user service. If startup fails, check `local-api
doctor`, the user journal and whether another process is using the configured
port.
