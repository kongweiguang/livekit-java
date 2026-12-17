<!-- @author kongweiguang -->

# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-12-18

Initial public release of the Apache-2.0 licensed LiveKit Java realtime SDK.

### Added

- **Core runtime** — Direct JNA bridge to the official Rust `livekit-ffi` v0.18.0 library with isolated `FfiRuntime` lifecycle (`NEW → RUNNING → CLOSING → CLOSED`, terminal `FAILED`), deterministic callback lanes, owned-handle cleanup and panic isolation. No Python sidecar and no `--enable-preview` flags.
- **Rooms, participants, tracks and data packets** — `Room`, `LocalParticipant`, `RemoteParticipant`, `LocalTrack` / `RemoteTrack` publications, track subscriptions, metadata/name updates, transcription and DTMF, plus reliable/lossy `DataPacket` messaging.
- **Realtime audio** — 48 kHz PCM `AudioFrame` capture and playout, `AudioSource`, `AudioStream`, local/remote audio tracks, PCM/WAV export, `AudioResampler`, `AudioMixer`, `AudioFilter`, `FrameProcessor` and APM (`AudioProcessingModule`) integration.
- **Realtime video** — RGBA/BGRA/I420 frame capture with `VideoSource`, `LocalVideoTrack`, `VideoStream`, `EncodedVideoSource`, pixel-layout conversion via `VideoFrame.convert(...)` and `AVSynchronizer` for timed audio/video playout.
- **Text and byte data streams** — One-shot and incremental `TextStreamWriter` / `ByteStreamWriter`, topic handlers with `TextStreamReader` / `ByteStreamReader`, and file streaming helpers.
- **Bidirectional RPC** — Sync and async RPC method handlers, outgoing interceptors, `RpcError` propagation and request timeouts.
- **End-to-end encryption (E2EE)** — `E2EEOptions`, `KeyProvider` shared-key management, ratcheting and per-participant key export/import.
- **DataTrack** — Local and remote `DataTrack` publishing, subscriptions and `DataTrackStream` frame consumption.
- **APM and RTC stats** — Native echo cancellation/noise suppression/gain control with filter and frame processors, plus session and per-track `RtcStats` reports.
- **Five-platform native classifier packaging** — `livekit-rtc-natives` publishes independently classified JARs for `windows-x86_64`, `linux-x86_64`, `linux-aarch64`, `macos-arm64` and `macos-x86_64`; the default, sources and Javadoc JARs contain no native binaries. Native libraries are extracted atomically from the classpath JAR under `${java.io.tmpdir}/livekit-ffi-cache/0.18.0/`.
- **Release and CI infrastructure** — Stock JDK 21 packaged-consumer verification, WSL LiveKit E2E suite, GitHub Actions CI across Linux/Windows/macOS, Maven Central `ossrh` publishing profile (Central Publishing Plugin + GPG signing) and `v*` tag release workflow.

[Unreleased]: https://github.com/kongweiguang/livekit-java/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/kongweiguang/livekit-java/releases/tag/v0.1.0
