import ClickHouseNative
import Foundation

// A tour of the driver. Needs ClickHouse 22.8 or newer:
//
//     docker run --rm -p 9000:9000 -e CLICKHOUSE_PASSWORD=secret clickhouse/clickhouse-server
//     CLICKHOUSE_PASSWORD=secret swift run ClickHouseNativeSample

struct Visit: Codable, Sendable {
    enum Device: String, Codable, Sendable { case phone, desktop }

    let time: Date
    let userID: UInt64
    let page: String
    let device: Device
    let duration: Double?
    let tags: [String]
}

func makeVisit(_ index: Int) -> Visit {
    Visit(
        time: Date(timeIntervalSinceNow: -Double(index)),
        userID: UInt64(index % 100),
        page: ["/", "/docs", "/blog"][index % 3],
        device: index.isMultiple(of: 2) ? .phone : .desktop,
        duration: index % 5 == 0 ? nil : Double(index % 60),
        tags: ["sample"]
    )
}

let environment = ProcessInfo.processInfo.environment
let config = CHConfig(
    host: environment["CLICKHOUSE_HOST"] ?? "127.0.0.1",
    port: environment["CLICKHOUSE_PORT"].flatMap { Int($0) },
    password: environment["CLICKHOUSE_PASSWORD"] ?? ""
)

func tour(_ client: ClickHouseClient) async throws {
    let server = client.server
    print("Connected to ClickHouse \(server.version) (\(server.name), \(server.timeZone))")

    // A temporary table lives as long as the session.
    try await client.execute("""
        CREATE TEMPORARY TABLE visits (
            time DateTime64(3), user_id UInt64, page LowCardinality(String), device Enum8('phone' = 1, 'desktop' = 2),
            duration Nullable(Float64), tags Array(String)
        )
        """)

    // Insert models. `userID` finds the column `user_id`.
    try await client.insert(into: "visits", (0..<10_000).map(makeVisit))

    // Insert columns. The missing ones get their default.
    try await client.insert(into: "visits", columns: ["user_id": [1, 2], "page": ["/", "/about"], "device": ["phone", "desktop"]])

    // One value.
    let count = try await client.queryOne("SELECT count() FROM visits", as: Int.self) ?? 0
    print("Inserted \(count) visits")

    // Models. The values of parameters are sent apart from the SQL.
    struct PageStatistics: Decodable { let page: String, visits: Int, averageDuration: Double? }
    let statistics = try await client.query(
        """
        SELECT page, count() AS visits, avg(duration) AS average_duration FROM visits
        WHERE time > {since:DateTime} GROUP BY page ORDER BY visits DESC LIMIT {limit:UInt8}
        """,
        parameters: ["since": Date(timeIntervalSinceNow: -7_200), "limit": 5],
        as: PageStatistics.self
    )
    for page in statistics { print(page.page, page.visits, page.averageDuration ?? "-") }

    // Rows, read from the server as the loop goes on.
    for try await row in try await client.query("SELECT user_id, max(time) AS last FROM visits GROUP BY user_id ORDER BY last DESC LIMIT 3") {
        print("User \(try row.value("user_id", as: Int.self)) was here at \(try row.value("last", as: Date.self))")
    }

    // Columns, the fastest way to read many values.
    let durations = try await client.query("SELECT duration FROM visits WHERE duration IS NOT NULL").column("duration", as: Double.self)
    print("Longest visit: \(durations.max() ?? 0) s")

    // Progress and statistics.
    for try await event in try await client.events("SELECT sum(number) FROM numbers(100000000)") {
        if case .progress(let progress) = event { print("Read \(progress.readRows) more rows") }
        if case .profile(let profile) = event { print("Finished with \(profile.rows) row") }
    }

    // Errors of the server keep the client usable.
    do {
        try await client.execute("SELECT * FROM no_such_table")
    } catch CHError.server(let error) {
        print("The server says: code \(error.code), \(error.message.prefix(60))...")
    }
}

try await ClickHouseClient.withClient(config) { client in
    try await client.withSession(tour)

    // Queries of several tasks run in parallel, each on its own connection.
    let start = ContinuousClock.now
    try await withThrowingTaskGroup(of: Void.self) { group in
        for _ in 0..<4 { group.addTask { try await client.execute("SELECT sleep(0.5)") } }
        try await group.waitForAll()
    }
    print("Four queries of 0.5 s took \(ContinuousClock.now - start)")
}
