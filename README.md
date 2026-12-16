# Kick chat for TikTools

Experimental read-only provider for the [TikTools LIVE SDK](https://github.com/RemakeLive/tiktools-provider-sdk). Each subscription starts a separate process. The [Kick library](https://github.com/RemakeLive/kick-rust) handles room lookup and the WebSocket. Guest access and compatibility with live channels still require a manual pilot. No signed release is available.

## Try a local build

Use a recent stable Rust toolchain. Linux builds need pkg-config and OpenSSL and libcurl development headers. With the TikTools CLI built in a sibling checkout, run these commands from this repository.

```sh
cargo build --locked
mkdir -p target/local
cp provider.json target/debug/tiktools-provider-kick target/local/
export TIKTOOLS_HOME="$(mktemp -d)"
cli=../TikTools-app/target/debug/tiktools
"$cli" --standalone provider link "$PWD/target/local"
"$cli" --standalone provider info org.remakelive.kick
```

Launch TikTools with the same TIKTOOLS_HOME. In Connections, choose Kick and enter the name of a channel you have permission to test. Check the feed, reconnect and disconnect while chat is idle. Unlink the local build after closing the host with `"$cli" --standalone provider unlink org.remakelive.kick`. Local links trust subsequent changes in that directory.

## Transport and testing

The adapter waits for subscription acknowledgement within an eight-second startup budget. It keeps the original channel ID, reports the resolved room separately, and rejects events from other rooms. It remembers the most recent 512 message IDs across up to three reconnects. The incoming queue holds 128 entries and overflow is reported as a gap. Closing the host pipe ends the process.

The pinned library revision includes [the idle reader fix](https://github.com/RemakeLive/kick-rust/pull/2). Run `cargo test --locked` for offline checks of payload bounds, the executable handshake, invalid input and a subprocess chat replay with a simulated transport. The manual workflow adds Windows checks. No credentials or live Kick traffic are needed for tests.

Follow the [pilot checklist](https://github.com/RemakeLive/TikTools-app/issues/307) before distribution. Sending messages, moderation, discovery and authenticated access are outside this pilot.
