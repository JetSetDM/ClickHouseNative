# ClickHouseNative

A ClickHouse client for Swift that speaks the native TCP protocol. Built on SwiftNIO for async/await.

- Streams results as you read them, so memory use doesn't grow with result size.
- Stores columns as typed arrays. Reading 30 million numbers takes about a third of a second.
- Reads and inserts `Codable` models without spelling out column types.
- Pools connections so concurrent tasks run queries in parallel.
- Sends query parameters separately from SQL to prevent SQL injection.
- Never changes values silently: if a value doesn't fit, you get an error. Only standard fractional rounding applies (`Double` to `Float32`, extra decimal digits, and dates rounded to the column's precision).
- Supports LZ4 compression, TLS, multiple hosts, reconnecting, task cancellation, and SwiftLog.

The API may still change before 1.0.

## Installation

```swift
.package(url: "https://github.com/JetSetDM/ClickHouseNative.git", .upToNextMinor(from: "0.2.0"))
```

Requires Swift 6.0 and macOS 15, iOS 18, tvOS 18, visionOS 2, watchOS 11, or Linux, with no external system libraries to install.

Tested with ClickHouse 22.2, 23.3, 23.12, 24.8, 25.9, and 26.9.

## Quick start

```swift
import ClickHouseNative

struct User: Codable {
    let id: UInt64
    let name: String
    let email: String?
}

let client = try await ClickHouseClient(CHConfig(host: "127.0.0.1", password: "secret"))

try await client.execute("""
    CREATE TABLE IF NOT EXISTS users (id UInt64, name String, email Nullable(String)) ENGINE = MergeTree ORDER BY id
    """)

try await client.insert(into: "users", [
    User(id: 1, name: "Ann", email: nil),
    User(id: 2, name: "Bob", email: "bob@example.com")
])

let users = try await client.query("SELECT * FROM users", as: User.self)
let count = try await client.queryOne("SELECT count() FROM users", as: Int.self)

await client.close()
```

See [Sample/main.swift](Sample/main.swift) for more examples.

## Reading

```swift
// All rows as models
let users = try await client.query("SELECT * FROM users", as: User.self)

// Stream models one by one for results that don't fit in memory
for try await user in try await client.query("SELECT * FROM users").decode(User.self) {
    print(user.name)
}

// Rows without a model
for try await row in try await client.query("SELECT id, name FROM users") {
    print(try row.value("id", as: UInt64.self), row["name"] ?? "NULL")
}

// Whole columns, the fastest way
let ids = try await client.query("SELECT id FROM users").column("id", as: UInt64.self)
for try await block in try await client.query("SELECT id, name FROM users").blocks {
    let ids = try block.column("id", as: UInt64.self)
    let names = try block.column("name", as: String.self)
    print(zip(ids, names).map { "\($0): \($1)" })
}
```

- Model properties match columns by name, including camelCase to snake_case (`userName` matches `user_name`).
- `queryOne` returns the first row (or `nil` if empty) and tells the server to stop if more data follows.
- Each result can be read only once. Breaking out of a loop early stops the query. If your task is cancelled or the client closes, iteration throws so a partial result never looks complete.
- An open result holds a pool connection until you finish reading it or drop it.
- If you pause reading longer than the server's `send_timeout` (300 s by default), ClickHouse drops the query.

## Parameters

Pass values with `{name:Type}` placeholders. They are sent separately from the SQL, so user input cannot alter the query:

```swift
let found = try await client.query(
    "SELECT * FROM users WHERE id > {id:UInt64} AND name IN {names:Array(String)} LIMIT {limit:UInt32}",
    parameters: ["id": 0, "names": ["Ann", "it's Bob"], "limit": 10],
    as: User.self
)
let total = try await client.queryOne("SELECT count() FROM {table:Identifier}", parameters: ["table": "users"], as: Int.self)
```

Use any ClickHouse type in the placeholder and pass any Swift value that fits a column of that type: `Date`, `UUID`, optionals, arrays, or dictionaries. Values that don't fit throw an error. Use `Identifier` for table and column names.

Parameters require ClickHouse 22.8+. Before 26.9, a parameter can't share its name with a multi-word setting such as `max_threads`, and very large or small `Float64` values can be off in the last digit.

## Inserting

```swift
// Models
try await client.insert(into: "users", [User(id: 3, name: "Eve", email: nil)])

// Columns
try await client.insert(into: "users", columns: ["id": [4, 5], "name": ["Kim", "Lee"]])

// Stream any AsyncSequence of models in batches as they arrive
let newUsers = AsyncStream<User> { continuation in
    for id in 100..<100_000 { continuation.yield(User(id: UInt64(id), name: "user \(id)", email: nil)) }
    continuation.finish()
}
try await client.insert(into: "users", newUsers)

// Stream blocks directly, the fastest way to copy data between tables or servers
try await client.insert(into: "users", client.query("SELECT * FROM users WHERE id < 3").blocks)
```

ClickHouse supplies the column types. Omitted columns get their default values, and table and column names are quoted automatically. Pass `table` or `database.table` to `into:`; if a name contains a dot, pass `database:` separately. One large insert is much better for ClickHouse than many small ones.

For models, columns, and blocks, all values are checked before anything is sent: if a value doesn't fit its column, `insert` throws and nothing is inserted. Large inserts are split into multiple blocks on the wire, so if the connection drops mid-insert, earlier blocks may already be in the table.

An insert from an `AsyncSequence` sends rows in batches as they arrive (at least once a second while rows come in) and finishes when the sequence ends. ClickHouse commits rows in chunks of about a million. If the sequence throws, a value doesn't fit, or the task is cancelled, only uncommitted rows are dropped, so earlier rows can end up in the table (ClickHouse 22 keeps everything that has arrived). For an unbounded sequence, end the insert periodically and start a new one.

## Settings, query ID, progress

Pass per-query `settings` or a custom `id` on queries and inserts, or use `events(_:)` to read progress and stats alongside data:

```swift
let result = try await client.query(
    "SELECT number FROM numbers(1000)",
    settings: ["max_threads": 4, "max_execution_time": 30],
    id: "report-42"
)
try await print(result.column("number", as: Int.self).count)

for try await event in try await client.events("SELECT sum(number) FROM numbers(100000000)") {
    switch event {
    case .progress(let progress): print("read \(progress.readRows) more rows")
    case .data(let block): print(try block.rows.first?.value(at: 0, as: UInt64.self) ?? 0)
    case .totals, .extremes, .profile: break
    }
}
```

## Connection

```swift
var config = CHConfig(hosts: [CHHost("ch-1", port: 9440), CHHost("ch-2", port: 9440)])
config.user = "app"
config.password = "secret"
config.database = "analytics"
config.tls = CHTLS(authorities: .file("/etc/ssl/my-ca.crt"))
config.connectTimeout = .seconds(5)
config.queryTimeout = .seconds(120)
config.settings = ["max_memory_usage": 4_000_000_000]
config.pool.maxConnections = 16
config.pool.waitTimeout = .seconds(10)
config.logger = Logger(label: "clickhouse") // needs `import Logging`
```

- Share one `ClickHouseClient` across your application. It opens up to `maxConnections` connections (8 by default) on demand, spreads them across your hosts, and closes connections idle for 5 minutes.
- Every running query, insert, and open result holds one connection. When all connections are busy, new queries wait up to `waitTimeout` (60 s by default). Broken connections are replaced automatically on the next query.
- You can run queries inside a result loop. If open loops use all connections, the client buffers their remaining rows in memory, up to `config.pool.maxBufferedBytes` (256 MB) total.
- `queryTimeout` (60 s by default) limits how long the server can go silent between packets, not total query duration. Statements that send nothing until finished, like `OPTIMIZE ... FINAL`, need a longer per-query timeout: `client.execute(sql, timeout: .seconds(3600))`.
- `close()` waits for running statements and inserts to finish, but stops open results and `AsyncSequence` inserts.

### Sessions

Because pooled queries can run on different connections, temporary tables, `SET`, and `USE` require a session and are refused outside one. `withSession` gives you a dedicated connection and throws if it drops, rather than silently reconnecting without your session state:

```swift
let found = try await client.withSession { session in
    try await session.execute("CREATE TEMPORARY TABLE ids (id UInt64)")
    try await session.insert(into: "ids", columns: ["id": [1, 2]])
    return try await session.query("SELECT * FROM users WHERE id IN ids", as: User.self)
}
```

### Logging, threading, and compression

- Logging records connections and queries at `debug`, and SQL text at `trace`. Parameter values and passwords are never logged.
- Networking runs on SwiftNIO's shared event loop group by default. Set `config.eventLoopGroup` to use your own.
- Compression is enabled by default. Newer servers (seen on 26.9) prefer ZSTD, which this driver doesn't support, so it requests LZ4 on each query. Users with `readonly=1` cannot change settings per query: either set `network_compression_method` to `LZ4` in their server profile or connect with `compression: false`.

## Errors

The driver throws `CHError`. Server errors keep ClickHouse's error code:

```swift
do {
    try await client.execute("SELECT * FROM no_such_table")
} catch CHError.server(let error) where error.code == 60 {
    print("No such table: \(error.message)")
}
```

For retries, check the error case: `unavailable` means the query was never sent, so retrying is safe; `timeout` and `connection` mean the server may have run it.

Models can also throw `EncodingError` or `DecodingError`, and cancelled tasks throw `CancellationError`.

## Types

| ClickHouse | Swift |
|---|---|
| `Int8` ... `Int128`, `UInt8` ... `UInt128` | Matching Swift integer type, or any integer type that fits the values |
| `Int256`, `UInt256` | `CHInt256`, `CHUInt256` |
| `Float32`, `Float64` | `Float`, `Double` |
| `Decimal` | `CHDecimal` (exact, up to 76 digits), `Decimal` (up to 38 digits), `String`, `Double` (reading only) |
| `Bool` | `Bool` |
| `String` | `String`; `Data` for raw or non-UTF-8 bytes |
| `FixedString` | `Data`; `String` (trailing zero padding stripped) |
| `Date`, `Date32`, `DateTime`, `DateTime64` | `Date` in UTC (rounded down to the day or second, or nearest `DateTime64` tick); `Int64` for raw values |
| `UUID` | `UUID`, `String` |
| `IPv4`, `IPv6` | `String`; `UInt32` (`IPv4`) or `Data` (`IPv6`) |
| `Enum8`, `Enum16` | `String`, or an enum with `String` raw values |
| `Nullable(T)` | `T?` |
| `Array(T)` | `[T]` |
| `Map(K, V)` | `[K: V]`; `CHPairs` when keys can repeat |
| `Tuple(a T, b U)`, `Array(Tuple(...))`, `Map(K, Tuple(...))` | Nested `Codable` model, array, or dictionary of models |
| `Tuple(T, T)` | `[T]` |
| `LowCardinality(T)`, `SimpleAggregateFunction(f, T)` | Same as `T` |
| `JSON` | `String` (ClickHouse 24.10+) |
| `Point`, `Ring`, `Polygon`, `MultiPolygon` | `CHPoint`, `[CHPoint]`, ... |

Not supported yet: `AggregateFunction`, `Variant`, `Dynamic`, and `Interval`.

To read a `JSON` column, enable `output_format_native_write_json_as_string` for the query, or select `toString(column)`.

Custom Swift types work too if they conform to `CHValue`. An enum with raw values needs one line:

```swift
enum Status: String, Codable { case active, blocked }
extension Status: CHValue {}
```

## Development

```bash
swift test                      # without a server
Scripts/test.sh 24.8 26.9       # everything, in Docker
swift run -c release ClickHouseNativeBench
```

Changes are listed in [CHANGELOG.md](CHANGELOG.md).

## License

Apache License 2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE).
