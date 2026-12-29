# Changelog

Versions follow [Semantic Versioning](https://semver.org). Before 1.0, minor releases may change the API.

## 0.2.0 (not released yet)

First tagged release.

- Streaming results read on demand as `Codable` models, rows, blocks, or typed columns.
- Inserts from models, column arrays, blocks, or any `AsyncSequence` of models or blocks.
- Typed query parameters using `{name:Type}` placeholders and Swift values via `parameters:`.
- Per-client connection pooling, with `withSession` for temporary tables, `SET`, and `USE`.
- Bundled LZ4 compression, with no system libraries to install.
- Multiple hosts, reconnecting, timeouts, task cancellation, and TLS with client certificates.
- Query progress, totals, extremes, and profile statistics, plus SwiftLog logging.
- Tested with ClickHouse 22.2 through 26.9 on macOS and Linux. Also builds for iOS, tvOS, visionOS, and watchOS.

If you used the `main` branch before December 2026, almost every call has changed. These behavior changes are easy to miss:

- Values that don't fit their column or Swift type now throw instead of falling back to defaults or losing digits.
- `SET`, `USE`, and temporary tables require `withSession` because pooled queries use different connections; elsewhere they throw.
- Results can be read only once, and iterating throws if a result is cut short.
- Apple platforms now need macOS 15, iOS 18, tvOS 18, visionOS 2, or watchOS 11.

Known limits: `AggregateFunction`, `Variant`, `Dynamic`, and `Interval` columns and ZSTD compression aren't supported yet; query parameters require ClickHouse 22.8+.
