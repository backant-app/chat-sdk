# Changelog

All notable changes to `@backant-app/chat-sdk` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.3] - 2026-12-26

### Changed
- Expanded `README.md` with complete installation, subpath export reference, Backant Contract v2 `createChatEngine` + `ctx.services.streams` backend example, `useChat()` React hook example, and pure DAG tree helper documentation.
- Added `homepage` metadata in `package.json` pointing to `https://backant.app/docs/sdks.html#chat-sdk`.

## [0.1.2] - 2026-12-21

### Changed
- Switched npm publishing to GitHub Actions OIDC Trusted Publishing.

## [0.1.1] - 2026-12-21

### Added
- Initial public release of `@backant-app/chat-sdk` (`0.1.1`) with immutable message tree / DAG (`tree.ts`), durable resumable SSE transport (`transport.ts`), headless `ChatClient` (`client.ts`), `useChat()` React hook (`react.ts`), and composable `createChatEngine()` server engine (`server.ts`) supporting `server`, `suspend`, and `artifact` tool lifecycles.
