import ClickHouseNative
import Foundation

// Measures reading and inserting against a real server.
//
//     CLICKHOUSE_HOST=127.0.0.1 swift run -c release ClickHouseNativeBench [scenario ...]

struct User: Codable, Sendable {
    let id: UInt64
    let name: String
    let score: Double
    let note: String?
}

let environment = ProcessInfo.processInfo.environment
let config = CHConfig(
    host: environment["CLICKHOUSE_HOST"] ?? "127.0.0.1",
    port: environment["CLICKHOUSE_PORT"].flatMap { Int($0) },
    user: environment["CLICKHOUSE_USER"] ?? "default",
    password: environment["CLICKHOUSE_PASSWORD"] ?? "",
    compression: environment["CLICKHOUSE_COMPRESSION"] != "0"
)
let rows = 3_000_000
let table = "clickhouse_native_bench_" + UUID().uuidString.replacing("-", with: "")
let usersQuery = "SELECT number AS id, concat('user ', toString(number)) AS name, number / 7 AS score, number % 2 = 0 ? 'note' : NULL AS note FROM numbers(\(rows))"

let users = (0..<1_000_000).map { User(id: $0, name: "user \($0)", score: Double($0) / 7, note: $0 % 2 == 0 ? "note" : nil) }

let scenarios: [(name: String, run: @MainActor (ClickHouseClient) async throws -> Int)] = [
    ("read numbers as columns", { client in
        try await client.query("SELECT number FROM numbers(\(rows * 10))").column("number", as: UInt64.self).count
    }),
    ("read strings as columns", { client in
        try await client.query("SELECT toString(number) AS s FROM numbers(\(rows))").column("s", as: String.self).count
    }),
    ("read rows on the main actor", { client in
        var count = 0
        for try await row in try await client.query(usersQuery) { count += try row.value("id", as: UInt64.self) == 0 ? 1 : 1 }
        return count
    }),
    ("read models", { client in
        var count = 0
        for try await user in try await client.query(usersQuery).decode(User.self) { count += user.name.isEmpty ? 0 : 1 }
        return count
    }),
    ("insert columns", { client in
        let ids = users.map(\.id), names = users.map(\.name), scores = users.map(\.score), notes = users.map(\.note)
        try await client.insert(into: table, columns: ["id": ids, "name": names, "score": scores, "note": notes])
        return ids.count
    }),
    ("insert models", { client in
        try await client.insert(into: table, users)
        return users.count
    }),
    ("stream models", { client in
        try await client.insert(into: table, AsyncStream { continuation in
            for user in users { continuation.yield(user) }
            continuation.finish()
        })
        return users.count
    }),
    ("small queries in turn", { client in
        for number in 0..<3_000 { _ = try await client.queryOne("SELECT \(number)", as: Int.self) }
        return 3_000
    }),
    ("small queries from 64 tasks", { client in
        try await withThrowingTaskGroup(of: Void.self) { group in
            for task in 0..<64 {
                group.addTask { for number in 0..<150 { _ = try await client.queryOne("SELECT \(task * number)", as: Int.self) } }
            }
            try await group.waitForAll()
        }
        return 64 * 150
    })
]

let wanted = CommandLine.arguments.dropFirst()
let client = try await ClickHouseClient(config)
try await client.execute("CREATE TABLE \(table) (id UInt64, name String, score Float64, note Nullable(String)) ENGINE = Null")
for (name, run) in scenarios where wanted.isEmpty || wanted.contains(where: { name.contains($0) }) {
    let start = ContinuousClock.now
    let count = try await run(client)
    let time = ContinuousClock.now - start
    var usage = rusage()
    #if os(Linux)
    getrusage(__rusage_who_t(RUSAGE_SELF.rawValue), &usage)
    let peak = usage.ru_maxrss / 1024
    #else
    getrusage(RUSAGE_SELF, &usage)
    let peak = usage.ru_maxrss / 1_048_576
    #endif
    let title = name.padding(toLength: 30, withPad: " ", startingAt: 0)
    print("\(title) \(count) rows in \(time.formatted(.units(allowed: [.milliseconds]))), peak \(peak) MB")
}
try await client.execute("DROP TABLE \(table)")
await client.close()
