# Changes by play.cloud

This is moonlight-web-stream 3.0.2 by MrCreativ3001, changed on 2026-12-14 and published under the same licence (GPL-3.0-or-later).

A request carrying the `x-cg-join` header joins the running session instead of starting one. The guest receives the same video and sound, and may send only controller input, on controller numbers 4 to 15. Every guest is given their own numbers, so up to three guests can play on one session. An `x-cg-places` header lowers that limit, a guest whose connection drops has their buttons released, and their place can be taken over while they are gone. `POST /api/host/kick?host_id&app_id[&friend]` removes every guest, or the one named by the `x-cg-friend` header. An `x-cg-guard` header on the owner stream drops the Windows key, Alt+Tab, Alt+Esc and Ctrl+Esc. No more than four controllers are plugged in at once. Each new connection starts on the next UDP port.

Build for Windows:

    cargo build --release --locked --target x86_64-pc-windows-gnu
