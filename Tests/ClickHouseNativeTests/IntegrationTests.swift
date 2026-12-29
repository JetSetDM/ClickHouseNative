import Foundation
import Logging
import Synchronization
import Testing
@testable import ClickHouseNative

private let environment = ProcessInfo.processInfo.environment

private func serverConfig() -> CHConfig {
    CHConfig(
        host: environment["CLICKHOUSE_HOST"] ?? "127.0.0.1",
        port: environment["CLICKHOUSE_PORT"].flatMap { Int($0) },
        user: environment["CLICKHOUSE_USER"] ?? "default",
        password: environment["CLICKHOUSE_PASSWORD"] ?? "",
        compression: environment["CLICKHOUSE_COMPRESSION"] != "0"
    )
}

/// Connects, creates a table with a unique name and drops it afterwards.
private func withTable(
    _ columns: String,
    engine: String = "Memory",
    config: CHConfig = serverConfig(),
    _ body: (ClickHouseClient, String) async throws -> Void
) async throws {
    let table = "swift_native_" + UUID().uuidString.replacing("-", with: "")
    let client = try await ClickHouseClient(config)
    // Both are needed only by old servers: geo types used to be experimental, and arrays of tuples became separate columns.
    let settings: CHSettings = ["allow_experimental_geo_types": true, "flatten_nested": false]
    try await client.execute("CREATE TABLE \(table) (\(columns)) ENGINE = \(engine)", settings: settings)
    do {
        try await body(client, table)
    } catch {
        try? await client.execute("DROP TABLE \(table)")
        await client.close()
        throw error
    }
    try await client.execute("DROP TABLE \(table)")
    await client.close()
}

private func hasSetting(_ name: String, _ client: ClickHouseClient) async throws -> Bool {
    try await client.queryOne("SELECT count() FROM system.settings WHERE name = '\(name)'", as: Int.self) == 1
}

@Suite(.timeLimit(.minutes(2)), .enabled(if: environment["CLICKHOUSE_HOST"] != nil, "Set CLICKHOUSE_HOST to run"))
struct IntegrationTests {
    struct User: Codable, Equatable, Sendable {
        let id: UInt64
        let userName: String
        let score: Double?
    }

    // MARK: Queries

    @Test(arguments: [false, true]) func modelsGoThereAndBack(compression: Bool) async throws {
        var config = serverConfig()
        config.compression = compression
        let users = (0..<1_000).map { User(id: $0, userName: "user \($0)", score: $0 % 3 == 0 ? nil : Double($0) / 3) }
        try await withTable("id UInt64, user_name String, score Nullable(Float64), created DateTime DEFAULT now()", config: config) { client, table in
            try await client.insert(into: table, users)
            #expect(try await client.query("SELECT * FROM \(table) ORDER BY id", as: User.self) == users)
            #expect(try await client.queryOne("SELECT * FROM \(table) WHERE id = 7", as: User.self) == users[7])
            #expect(try await client.queryOne("SELECT * FROM \(table) WHERE id = 7000", as: User.self) == nil)
            // Columns without a property get their default.
            #expect(try await client.queryOne("SELECT count() FROM \(table) WHERE created > now() - 60", as: Int.self) == 1_000)
        }
    }

    @Test func queryIDAndSettingsReachTheServer() async throws {
        let client = try await ClickHouseClient(serverConfig())
        let id = UUID().uuidString
        let threads = 3
        let sum = try await client.queryOne("SELECT queryID() || '/' || toString(getSetting('max_threads'))", settings: ["max_threads": threads], id: id, as: String.self)
        #expect(sum == "\(id)/3")
        await expectError(where: { $0.server?.code == 115 }) { try await client.execute("SELECT 1", settings: ["no_such_setting": 1]) }
        #expect(try await elapsed { try await client.ping() } < .seconds(3))
        // The server sends its log along with the result; the driver skips it.
        try await client.execute("SELECT number FROM numbers(10)", settings: ["send_logs_level": "trace", "max_execution_time": 30])
        await client.close()
    }

    @Test func eventsReportEverything() async throws {
        let client = try await ClickHouseClient(serverConfig())
        var rows = 0, readRows: UInt64 = 0, totals: [Int] = [], extremes: [Int] = [], profile: CHProfile?
        let sql = "SELECT number % 10 AS k, count() AS c FROM numbers(100000) GROUP BY k WITH TOTALS ORDER BY k LIMIT 5"
        for try await event in try await client.events(sql, settings: ["extremes": true]) {
            switch event {
            case .data(let block):
                // Every block can be used without looking first.
                #expect(try block.column("k", as: Int.self).isEmpty == false)
                rows += block.rowCount
            case .progress(let progress): readRows += progress.readRows
            case .totals(let block): totals += try block.column("c", as: Int.self)
            case .extremes(let block): extremes += try block.column("k", as: Int.self)
            case .profile(let value): profile = value
            }
        }
        // Old servers count whole blocks, which is a little more.
        #expect(rows == 5 && readRows >= 100_000)
        #expect(totals == [100_000])
        #expect(extremes == [0, 4])
        #expect(profile?.appliedLimit == true && profile?.rowsBeforeLimit == 10)
        await client.close()
    }

    @Test func leavingEarlyAndNestedQueries() async throws {
        let client = try await ClickHouseClient(serverConfig())
        var seen = 0
        for try await row in try await client.query("SELECT number FROM system.numbers") {
            seen += try row.value(at: 0, as: Int.self) == seen ? 1 : 0
            if seen == 100_000 { break }
        }
        #expect(seen == 100_000)

        var pairs = 0
        for try await row in try await client.query("SELECT number FROM numbers(3)") {
            let number = try row.value(at: 0, as: Int.self)
            pairs += try await client.queryOne("SELECT \(number) + 1", as: Int.self) ?? 0
        }
        #expect(pairs == 6)
        async let first = client.queryOne("SELECT sleep(0.2) + 1", as: Int.self)
        async let second = client.queryOne("SELECT 2", as: Int.self)
        let both = try await (first, second)
        #expect(both.0 == 1 && both.1 == 2)
        await client.close()
    }

    @Test func largeResultsWithManyFrames() async throws {
        let client = try await ClickHouseClient(serverConfig())
        let result = try await client.query("SELECT number, repeat(toString(number), 50) AS s FROM numbers(300000)")
        var next: UInt64 = 0
        for try await block in result.blocks {
            let numbers = try block.column("number", as: UInt64.self), strings = try block.column("s", as: String.self)
            #expect(numbers.first == next && strings.last == String(repeating: "\(numbers.last!)", count: 50))
            next += UInt64(block.rowCount)
        }
        #expect(next == 300_000)
        await client.close()
    }

    // MARK: Parameters

    private func hasParameters(_ client: ClickHouseClient) -> Bool { client.server.revision >= CHProtocol.parameters }

    @Test func parametersKeepTheirValues() async throws {
        let client = try await ClickHouseClient(serverConfig())
        guard hasParameters(client) else {
            await expectError(where: { "\($0)".contains("22.8") }) { try await client.execute("SELECT {a:UInt8}", parameters: ["a": 1]) }
            // Nothing was sent, so the connection is fine.
            try await client.ping()
            return await client.close()
        }
        /// The server has to get the same value in the same type.
        func check<T: CHValue & Equatable>(_ type: String, _ value: T, isWrapped: Bool = false) async throws {
            let result = try await client.query("SELECT {p:\(type)} AS v, toTypeName(v) AS t", parameters: ["p": value])
            for try await row in result {
                #expect(try row.value("v", as: T.self) == value, "\(type)")
            }
        }
        let nasty = "it's \\ a \"test\" \n\t\r\0 {x:UInt8} é e\u{301} 😀 -- /* ' */ \\N $1 %s"
        try await check("String", nasty)
        try await check("Array(String)", [nasty, "", "'", "\\"])
        try await check("Map(String, Array(Nullable(String)))", [nasty: [nasty, nil], "": []])
        try await check("Nullable(String)", String?.none)
        try await check("Nullable(String)", String?.some("NULL"))
        try await check("LowCardinality(Nullable(String))", String?.some(nasty))
        try await check("String", Data([0, 1, 0xFF, 0x27, 0x5C, 0x0A]))
        try await check("UInt64", UInt64.max)
        try await check("Array(Int64)", [Int64.min, 0, Int64.max])
        try await check("Int256", CHInt256.min)
        try await check("UInt256", CHUInt256.max)
        try await check("Array(Float64)", [0.1, -0.0, .infinity, -.infinity, 1.0 / 3, 1e-7, 123_456_789.125] as [Double])
        try await check("Float32", Float(16_777_216.0))
        try await check("Bool", true)
        try await check("Decimal(38, 10)", CHDecimal("-1234567890123456789012345678.0123456789")!)
        try await check("Array(UUID)", [UUID(), UUID()])
        try await check("UUID", UUID())
        try await check("Array(Enum8('it\\'s' = 1, '}' = 2))", ["it's", "}"])
        try await check("Tuple(UInt8, UInt8)", [1, 2])
        try await check("FixedString(4)", Data([1, 2, 0, 0]))
        try await check("Date", Date(timeIntervalSince1970: 19_000 * 86_400))
        try await check("Date32", Date(timeIntervalSince1970: -20_000 * 86_400))
        // The time zone of the type changes how a time is shown, not the time itself.
        for zone in ["", "'UTC'", "'Asia/Tokyo'", "'America/New_York'"] {
            try await check("DateTime\(zone.isEmpty ? "" : "(\(zone))")", Date(timeIntervalSince1970: 1_700_000_000))
            try await check("Array(DateTime64(3\(zone.isEmpty ? "" : ", \(zone)")))", [Date(timeIntervalSince1970: 1_700_000_000.5), Date(timeIntervalSince1970: 7.25)])
        }
        // IP addresses are compared as text.
        try await check("IPv4", "192.168.0.1")
        try await check("IPv6", "2001:db8::1")
        // Two of these are also names of settings.
        let number = try await client.queryOne(
            "SELECT number FROM numbers(100) WHERE number >= {id:UInt64} LIMIT {limit:UInt8} OFFSET {offset:UInt8}",
            parameters: ["id": 10, "limit": 1, "offset": 5], as: Int.self
        )
        #expect(number == 15)
        await expectError(where: { $0.server?.code == 456 }) { try await client.execute("SELECT {a:UInt8} + {b:UInt8}", parameters: ["a": 1]) }
        await client.close()
    }

    @Test func parametersInStatements() async throws {
        try await withTable("id UInt64, name String") { client, table in
            guard hasParameters(client) else { return }
            try await client.execute(
                "INSERT INTO {table:Identifier} SELECT number, {name:String} FROM numbers({count:UInt64})",
                parameters: ["table": table, "name": "'; DROP TABLE \(table); --", "count": 10]
            )
            #expect(try await client.query("SELECT DISTINCT name FROM \(table)").column("name", as: String.self) == ["'; DROP TABLE \(table); --"])
            let ids = (0..<50_000).map { $0 * 2 }
            // Far more text than `max_query_size` would let through as SQL.
            let found = try await client.query(
                "SELECT id FROM \(table) WHERE id IN {ids:Array(UInt64)} ORDER BY id", parameters: ["ids": ids]
            ).column("id", as: Int.self)
            #expect(found == [0, 2, 4, 6, 8])
        }
    }

    // MARK: Pool

    @Test func queriesRunInParallel() async throws {
        var config = serverConfig()
        config.pool.maxConnections = 4
        let client = try await ClickHouseClient(config)
        let start = ContinuousClock.now
        try await withThrowingTaskGroup(of: Int?.self) { group in
            for number in 0..<8 { group.addTask { try await client.queryOne("SELECT sleep(0.5) + \(number)", as: Int.self) } }
            var sum = 0
            for try await number in group { sum += number ?? 0 }
            #expect(sum == 28)
        }
        let time = ContinuousClock.now - start
        #expect(time >= .seconds(1), "\(time)")
        await client.close()
    }

    @Test func nestedQueriesOfManyTasks() async throws {
        var config = serverConfig()
        config.pool.maxConnections = 4
        config.pool.waitTimeout = .seconds(30)
        let client = try await ClickHouseClient(config)
        let sum = try await withThrowingTaskGroup(of: Int.self) { group in
            for _ in 0..<16 {
                group.addTask {
                    var sum = 0
                    for try await block in try await client.query("SELECT number FROM numbers(300000)", settings: ["max_block_size": 50_000]).blocks {
                        sum += try await client.queryOne("SELECT \(block.rowCount)", as: Int.self) ?? 0
                    }
                    return sum
                }
            }
            return try await group.reduce(0, +)
        }
        #expect(sum == 16 * 300_000)
        await client.close()
    }

    @Test func settingsOfASessionStayThere() async throws {
        let client = try await ClickHouseClient(serverConfig())
        await expectError(where: { if case .needsSession = $0 { true } else { false } }) { try await client.execute("SET max_threads = 1") }
        let threads = try await client.withSession { session in
            try await session.execute("SET max_threads = 7")
            return try await session.queryOne("SELECT getSetting('max_threads')", as: Int.self)
        }
        #expect(threads == 7)
        #expect(try await client.queryOne("SELECT getSetting('max_threads')", as: Int.self) != 7)
        await client.close()
    }

    @Test func sparseColumnsAreReadCompletely() async throws {
        // Servers between 22.3 and 23.8 send such columns the way they are stored.
        let engine = "MergeTree ORDER BY id SETTINGS ratio_of_defaults_for_sparse_serialization = 0.1, min_bytes_for_wide_part = 0"
        try await withTable("id UInt64, n UInt32, s String, t Tuple(a UInt8, b String), e Enum8('a' = 1, 'b' = 2), none Int64", engine: engine) { client, table in
            try await client.execute("""
                INSERT INTO \(table) SELECT number, if(number % 100 = 7, number, 0), if(number % 50 = 0, toString(number), ''),
                    (number % 40 = 0, if(number % 30 = 0, 'x', '')), if(number % 20 = 0, 'b', 'a'), 0 FROM numbers(100000)
                """)
            var rows = 0
            for try await block in try await client.query("SELECT * FROM \(table) ORDER BY id").blocks {
                let ids = try block.column("id", as: Int.self)
                #expect(try block.column("n", as: Int.self) == ids.map { $0 % 100 == 7 ? $0 : 0 })
                #expect(try block.column("s", as: String.self) == ids.map { $0 % 50 == 0 ? "\($0)" : "" })
                let tuple = try #require(block["t"])
                #expect(try tuple.elements[0].values(as: Int.self) == ids.map { $0 % 40 == 0 ? 1 : 0 })
                #expect(try tuple.elements[1].values(as: String.self) == ids.map { $0 % 30 == 0 ? "x" : "" })
                #expect(try block.column("e", as: String.self) == ids.map { $0 % 20 == 0 ? "b" : "a" })
                #expect(try block.column("none", as: Int.self) == ids.map { _ in 0 })
                rows += ids.count
            }
            #expect(rows == 100_000)
        }
    }

    // MARK: Errors

    @Test func errorsKeepTheSession() async throws {
        let owner = try await ClickHouseClient(serverConfig())
        try await owner.withSession { client in
        try await client.execute("CREATE TEMPORARY TABLE t (x UInt8)")
        let failures: [(sql: String, settings: CHSettings, code: Int)] = [
            ("SELEC 1", [:], 62), ("SELECT * FROM no_such_table", [:], 60), ("SELECT throwIf(number = 100) FROM numbers(1000)", [:], 395),
            ("CREATE TABLE x (y UInt8) ENGINE = Memory", ["readonly": 1], 164),
            ("SELECT * FROM numbers(1000)", ["max_result_rows": 10, "result_overflow_mode": "throw"], 396),
            ("SELECT count() FROM numbers(100000000000)", ["max_execution_time": 1], 159)
        ]
        for (sql, settings, code) in failures {
            await expectError(where: { $0.server?.code == code }) { try await client.execute(sql, settings: settings) }
        }
        await expectError(where: { $0.server?.code == 60 }) { try await client.insert(into: "no_such_table", columns: ["x": [1]]) }
        await expectError(where: { "\($0)".contains("Column x") }) { try await client.insert(into: "t", columns: ["x": [300]]) }
        await #expect(throws: DecodingError.self) { try await client.queryOne("SELECT 'text'", as: Int.self) }
        #expect(try await client.queryOne("SELECT number FROM system.numbers", as: Int.self) == 0)
        try await client.insert(into: "t", columns: ["x": [1, 2]])
        #expect(try await client.queryOne("SELECT sum(x) FROM t", as: Int.self) == 3)
        }
        await owner.close()
    }

    @Test func lostSessionDoesNotTouchPermanentTables() async throws {
        try await withTable("x UInt8") { client, table in
            try await client.withSession { session in
                try await session.execute("CREATE TEMPORARY TABLE \(table) (x UInt8)")
                try await session.insert(into: table, columns: ["x": [1]])
                // After an unknown setting the server stays in the middle of the query, and the connection is useless.
                await expectError(where: { $0.server?.code == 115 }) { try await session.execute("SELECT 1", settings: ["no_such_setting": 1]) }
                do {
                    try await session.insert(into: table, columns: ["x": [2]])
                } catch CHError.connection {}
            }
            #expect(try await client.queryOne("SELECT count() FROM \(table)", as: Int.self) == 0)
        }
    }

    @Test func failedAndCancelledQueriesDoNotDisturbOthers() async throws {
        let client = try await ClickHouseClient(serverConfig())
        let failing = Task { try await client.execute("SELECT throwIf(sleep(0.3) = 0)") }
        try await Task.sleep(for: .milliseconds(50))
        let queued = (0..<2).map { _ in Task { try await client.execute("SELECT sleep(0.3)") } }
        await expectError(where: { $0.server?.code == 395 }) { try await failing.value }
        for task in queued { try await task.value }

        let cancelled = Task { try await client.execute("SELECT sleep(3)") }
        try await Task.sleep(for: .milliseconds(200))
        let start = ContinuousClock.now
        cancelled.cancel()
        await #expect(throws: CancellationError.self) { try await cancelled.value }
        #expect(.now - start < .seconds(2))
        try await client.ping()
        await client.close()
    }

    @Test func failoverAndSocketOptions() async throws {
        var config = serverConfig()
        config.hosts.insert(CHHost("127.0.0.1", port: 1), at: 0)
        config.socket.receiveBuffer = 256 * 1024
        config.socket.sendBuffer = 256 * 1024
        let client = try await ClickHouseClient(config)
        #expect(!client.server.version.isEmpty)
        await client.close()

        config = serverConfig()
        config.password = "wrong"
        let start = ContinuousClock.now
        await expectError(where: { $0.server != nil }) { try await ClickHouseClient(config) }
        #expect(.now - start < .seconds(5))
    }

    // MARK: Types

    /// Reads random values of every type, inserts them into a copy of the table and lets the server compare the two.
    @Test func randomValuesOfEveryTypeSurvive() async throws {
        let types = [
            "Bool", "Int8", "Int16", "Int32", "Int64", "Int128", "Int256", "UInt8", "UInt16", "UInt32", "UInt64", "UInt128", "UInt256",
            "Float32", "Float64", "Decimal(9, 2)", "Decimal(18, 5)", "Decimal(38, 10)", "Decimal(76, 20)", "String", "FixedString(7)", "UUID",
            "IPv4", "IPv6", "Date", "Date32", "DateTime", "DateTime('Asia/Tokyo')", "DateTime64(3)", "DateTime64(9, 'UTC')",
            "Enum8('a' = -1, 'b' = 2)", "Enum16('it\\'s' = 1, 'x' = 300)", "Nullable(String)", "Nullable(UInt32)",
            "LowCardinality(String)", "LowCardinality(Nullable(String))", "Array(String)", "Array(Array(Nullable(Int16)))",
            "Array(LowCardinality(Nullable(String)))", "Tuple(UInt8, String)", "Tuple(id UInt64, tags Array(String))",
            "Map(String, UInt64)", "Map(LowCardinality(String), Array(Nullable(Date)))", "Point", "Ring"
        ]
        let columns = types.enumerated().map { "c\($0) \($1)" }.joined(separator: ", ")
        try await withTable(columns) { client, table in
            let copy = table + "_copy"
            try await client.execute("CREATE TABLE \(copy) AS \(table) ENGINE = Memory", settings: ["allow_experimental_geo_types": true, "flatten_nested": false])
            // generateRandom does not support every type on every version, so find out which ones to skip. Only the server
            // may say no: any other error is a bug in the driver.
            var supported: [Int] = []
            for index in types.indices {
                let single = "c\(index) \(types[index])".replacing("\\", with: "\\\\").replacing("'", with: "\\'")
                do {
                    try await client.execute("SELECT * FROM generateRandom('\(single)', 1) LIMIT 1")
                    supported.append(index)
                } catch CHError.server(let error) where [10, 43, 48, 50].contains(error.code) {}
            }
            #expect(supported.count > types.count * 3 / 4, "\(types.indices.filter { !supported.contains($0) }.map { types[$0] })")
            let names = supported.map { "c\($0)" }.joined(separator: ", ")
            let random = supported.map { "c\($0) \(types[$0])" }.joined(separator: ", ").replacing("\\", with: "\\\\").replacing("'", with: "\\'")
            try await client.execute("INSERT INTO \(table) (\(names)) SELECT * FROM generateRandom('\(random)', 42, 10, 3) LIMIT 2000")
            for try await block in try await client.query("SELECT \(names) FROM \(table)").blocks {
                for row in block.rows { for column in block.columns.indices { _ = row[column] } }
                try await client.insert(into: copy, block)
            }
            for name in supported.map({ "c\($0)" }) {
                let hash = "SELECT groupBitXor(cityHash64(toString(\(name)))) + count() FROM"
                let expected = try await client.queryOne("\(hash) \(table)", as: UInt64.self)
                #expect(try await client.queryOne("\(hash) \(copy)", as: UInt64.self) == expected, "\(types[Int(name.dropFirst())!])")
            }
            try await client.execute("DROP TABLE \(copy)")
        }
    }

    @Test func swiftValuesMeanTheSameToTheServer() async throws {
        let columns = """
            s String, d Decimal(76, 3), e Enum8('it\\'s' = 1, 'b' = 2), m Map(String, UInt8), day Date32, at DateTime64(6, 'UTC'), t DateTime('Asia/Tokyo'),
            u UUID, ip IPv4, ip6 IPv6, big Int256, f FixedString(4), lc LowCardinality(Nullable(String)), agg SimpleAggregateFunction(max, UInt32), p Point
            """
        try await withTable(columns) { client, table in
            let digits = String(repeating: "7", count: 60) + ".125"
            try await client.insert(into: table, columns: [
                "s": [Data([0xFF, 0x00, 0x41])], "d": [digits], "e": ["it's"], "m": [CHPairs([("k", 1), ("k", 2)])],
                "day": [Date(timeIntervalSince1970: -43_200)], "at": [Int64(1_767_225_600_123_456)], "t": [Date(timeIntervalSince1970: 1_767_225_600)],
                "u": ["61f0c404-5cb3-11e7-907b-a6006ad3dba0"], "ip": ["1.2.3.4"], "ip6": ["2001:db8::1"], "big": [CHInt256.min], "f": ["ab"],
                "lc": [String?.none], "agg": [7], "p": [CHPoint(x: 1.5, y: -2)]
            ])
            let expressions = [
                "hex(s)": "FF0041", "toString(d)": digits, "toString(e)": "it's", "toString(mapValues(m))": "[1,2]", "toString(toInt32(day))": "-1",
                "toString(at)": "2026-01-01 00:00:00.123456", "toString(t)": "2026-01-01 09:00:00", "toString(u)": "61f0c404-5cb3-11e7-907b-a6006ad3dba0",
                "toString(ip)": "1.2.3.4", "toString(ip6)": "2001:db8::1", "toString(big)": CHInt256.min.description, "hex(f)": "61620000",
                "toString(lc IS NULL)": "1", "toString(agg)": "7", "toString(p)": "(1.5,-2)"
            ]
            for (expression, expected) in expressions {
                #expect(try await client.queryOne("SELECT \(expression) FROM \(table)", as: String.self) == expected, "\(expression)")
            }
        }
    }

    @Test func blocksMoveBetweenDifferentSchemas() async throws {
        let source = "at DateTime64(3, 'UTC'), day Date, kind Enum8('red' = 1, 'blue' = 2), n UInt32, s LowCardinality(String), f FixedString(4), l Array(UInt8), p Decimal(9, 2)"
        let target = "at DateTime64(6, 'UTC'), day DateTime('UTC'), kind Enum8('blue' = 1, 'red' = 2), n Nullable(Int64), s String, f String, l Array(Nullable(UInt32)), p Decimal(38, 4)"
        try await withTable(source) { client, from in
            try await withTable(target) { _, to in
                try await client.execute("INSERT INTO \(from) VALUES ('2023-11-14 22:13:20.123', '2024-02-03', 'red', 7, 'a', 'ab', [1, 2], 1.25), ('1969-12-31 23:59:59.999', '1970-01-01', 'blue', 0, '', '', [], -0.01)")
                for try await block in try await client.query("SELECT * FROM \(from)").blocks { try await client.insert(into: to, block) }
                let sql = "SELECT concat(toString(at), '|', toString(day), '|', toString(kind), '|', toString(n), '|', s, '|', f, '|', toString(l), '|', toString(p)) FROM \(to) ORDER BY n DESC"
                let rows = try await client.query(sql, as: String.self)
                #expect(rows == [
                    "2023-11-14 22:13:20.123000|2024-02-03 00:00:00|red|7|a|ab|[1,2]|1.25", "1969-12-31 23:59:59.999000|1970-01-01 00:00:00|blue|0|||[]|-0.01"
                ])
                await expectError(where: { "\($0)".contains("Column n") }) {
                    for try await block in try await client.query("SELECT -1 AS n").blocks { try await client.insert(into: from, block) }
                }
            }
        }
    }

    @Test func filteredLowCardinalityColumns() async throws {
        enum Status: String, Codable, CHValue { case active, blocked }
        try await withTable("id UInt8, s LowCardinality(String), n LowCardinality(Nullable(String))", engine: "MergeTree ORDER BY id") { client, table in
            try await client.insert(into: table, columns: ["id": [1, 2, 3], "s": ["active", "gone", "blocked"], "n": ["gone", "active", nil]])
            #expect(try await client.query("SELECT s FROM \(table) WHERE id != 2 ORDER BY id").column("s", as: Status.self) == [.active, .blocked])
            #expect(try await client.query("SELECT n FROM \(table) WHERE id > 1 ORDER BY id").column("n", as: Status?.self) == [.active, nil])
        }
    }

    @Test func nullColumns() async throws {
        let client = try await ClickHouseClient(serverConfig())
        let block = try #require(try await client.query("SELECT NULL AS a, number AS b, [NULL] AS c FROM numbers(3)").blocks.first { _ in true })
        #expect(try block.column("a", as: Int?.self) == [nil, nil, nil] && block.column("b", as: Int.self) == [0, 1, 2])
        #expect(try block.column("c", as: [String?].self) == [[nil], [nil], [nil]])
        #expect(try await client.queryOne("SELECT NULL", as: Int?.self) == .some(nil))
        #expect(try await client.queryOne("SELECT count() FROM numbers(0)", as: Int.self) == 0)
        #expect(try await client.queryOne("SELECT []", as: [Int].self) == [])
        await expectError(where: { "\($0)".contains("typo") }) { try await client.query("SELECT 1 AS foo WHERE 0").column("typo", as: Int.self) }
        // Servers disagree on whether an empty tuple exists, but not on the bytes that follow it.
        if let block = try? await client.query("SELECT tuple() AS t, 5 AS after FROM numbers(2)").blocks.first(where: { _ in true }) {
            #expect(try block.column("after", as: Int.self) == [5, 5])
        }
        await client.close()
    }

    @Test func floatsAndStringLengthsAtTheLimits() async throws {
        try await withTable("n UInt32, s String, f Float64") { client, table in
            let lengths = [0, 1, 127, 128, 16_383, 16_384, 70_000]
            let floats = [Double.infinity, -.infinity, .nan, -0.0, .leastNonzeroMagnitude, .greatestFiniteMagnitude, 0.1]
            try await client.insert(into: table, columns: ["n": lengths, "s": lengths.map { String(repeating: "x", count: $0) }, "f": floats])
            #expect(try await client.queryOne("SELECT countIf(length(s) = n) FROM \(table)", as: Int.self) == lengths.count)
            let result = try await client.query("SELECT * FROM \(table) ORDER BY n").blocks.first { _ in true }
            #expect(try result?.column("s", as: String.self).map(\.count) == lengths)
            #expect(try result?.column("f", as: Double.self).map(\.bitPattern) == floats.map(\.bitPattern))
        }
    }

    @Test func json() async throws {
        let client = try await ClickHouseClient(serverConfig())
        // The driver exchanges JSON as text, which needs this setting (ClickHouse 24.10+).
        let isSupported = try await hasSetting("output_format_native_write_json_as_string", client)
        await client.close()
        guard isSupported else { return }

        var config = serverConfig()
        config.settings = ["output_format_native_write_json_as_string": true, "allow_experimental_json_type": true]
        try await withTable("id UInt64, j JSON, p JSON(max_dynamic_paths=4, a UInt32), l Array(JSON), m Map(String, JSON)", config: config) { client, table in
            struct Row: Codable, Equatable { let id: Int, j: String, p: String, l: [String], m: [String: String] }
            let rows = [Row(id: 1, j: #"{"x":"one"}"#, p: #"{"a":5}"#, l: [#"{"k":"v"}"#, "{}"], m: ["q": "{}"]), Row(id: 2, j: "{}", p: #"{"a":6}"#, l: [], m: [:])]
            try await client.insert(into: table, rows)
            #expect(try await client.query("SELECT * FROM \(table) ORDER BY id", as: Row.self) == rows)
            #expect(try await client.queryOne("SELECT j.x::String FROM \(table) WHERE id = 1", as: String.self) == "one")
            let plain = try await ClickHouseClient(serverConfig())
            await expectError(where: { "\($0)".contains("output_format_native_write_json_as_string") }) {
                try await plain.queryOne("SELECT j FROM \(table)", as: String.self)
            }
            await plain.close()
        }
    }

    // MARK: Inserting

    @Test func columnListOrderAndDefaults() async throws {
        try await withTable("id UInt64, ts DateTime DEFAULT toDateTime(id), day Date MATERIALIZED toDate(ts), `odd name` String, n UInt32 ALIAS length(`odd name`)") { client, table in
            try await client.insert(into: table, columns: ["odd name": ["hello", "x"], "id": [86_401, 2]])
            struct Row: Decodable, Equatable { let id: Int, seconds: Int, days: Int, n: Int }
            let rows = try await client.query("SELECT id, toUnixTimestamp(ts) AS seconds, toUInt16(day) AS days, n FROM \(table) ORDER BY id", as: Row.self)
            #expect(rows == [Row(id: 2, seconds: 2, days: 0, n: 1), Row(id: 86_401, seconds: 86_401, days: 1, n: 5)])
            await expectError(where: { $0.server != nil }) { try await client.insert(into: table, columns: ["nope": [1]]) }
        }
    }

    @Test func columnNamesAreFoundLikeWhenReading() async throws {
        try await withTable("UserId UInt64, foo_bar UInt8, foobar UInt8, `we``ird \u{301}` UInt8") { client, table in
            struct Lower: Codable, Equatable { let userid: UInt64, fooBar: Int, foobar: Int }
            let row = Lower(userid: 1, fooBar: 4, foobar: 5)
            try await client.insert(into: table, [row])
            #expect(try await client.queryOne("SELECT concat(toString(foo_bar), toString(foobar)) FROM \(table)", as: String.self) == "45")
            #expect(try await client.queryOne("SELECT * FROM \(table)", as: Lower.self) == row)
            try await client.insert(into: table, database: "default", columns: [("we`ird \u{301}", [9])])
            #expect(try await client.queryOne("SELECT count() FROM \(table) WHERE `we``ird \u{301}` = 9", as: Int.self) == 1)
            await expectError(where: { "\($0)".contains("UserId") }) { try await client.insert(into: table, columns: ["userId": [1], "UserId": [2]]) }
        }
    }

    @Test func nestedModels() async throws {
        struct Point: Codable, Equatable { let x: Int, y: Double? }
        struct Track: Codable, Equatable { let trackId: Int, start: Point, path: [Point], labels: [String: String] }
        try await withTable("track_id UInt32, start Tuple(x Int32, y Nullable(Float64)), path Array(Tuple(x Int32, y Nullable(Float64))), labels Map(String, String)") { client, table in
            let tracks = [
                Track(trackId: 1, start: Point(x: 1, y: nil), path: [Point(x: 2, y: 0.5), Point(x: 3, y: nil)], labels: ["color": "red"]),
                Track(trackId: 2, start: Point(x: 4, y: 1), path: [], labels: [:])
            ]
            try await client.insert(into: table, tracks)
            #expect(try await client.query("SELECT * FROM \(table) ORDER BY track_id", as: Track.self) == tracks)
        }
    }

    @Test func largeAndManySmallInserts() async throws {
        try await withTable("id UInt64, s String") { client, table in
            let count = 200_000
            let strings = (0..<count).map { "\($0) some text that compresses well " + String(repeating: "ab", count: 20) }
            try await client.insert(into: table, columns: ["id": Array(0..<count), "s": strings])
            #expect(try await client.queryOne("SELECT sum(length(s)) FROM \(table)", as: Int.self) == strings.reduce(0) { $0 + $1.utf8.count })
            try await withThrowingTaskGroup(of: Void.self) { group in
                for batch in 0..<200 {
                    group.addTask { try await client.insert(into: table, columns: ["id": [count + batch], "s": ["small"]]) }
                }
                try await group.waitForAll()
            }
            #expect(try await client.queryOne("SELECT count() FROM \(table)", as: Int.self) == count + 200)
        }
    }

    @Test func modelsAndBlocksAreStreamed() async throws {
        try await withTable("id UInt64, user_name String, score Nullable(Float64)", engine: "MergeTree ORDER BY id") { client, table in
            let users = AsyncStream { continuation in
                for id in 0..<200_000 { continuation.yield(User(id: UInt64(id), userName: "user \(id)", score: id % 2 == 0 ? nil : 0.5)) }
                continuation.finish()
            }
            try await client.insert(into: table, users)
            let summary = "SELECT toString((count(), sum(id), uniqExact(user_name), countIf(score IS NULL))) FROM \(table)"
            #expect(try await client.queryOne(summary, as: String.self) == "(200000,19999900000,200000,100000)")
            // Reading and inserting at the same time takes two connections.
            try await client.insert(into: table, client.query("SELECT id + 200000 AS id, user_name, score FROM \(table)").blocks)
            #expect(try await client.queryOne("SELECT count() FROM \(table)", as: Int.self) == 400_000)
            try await client.insert(into: table, client.query("SELECT * FROM \(table) WHERE id < 10").decode(User.self))
            #expect(try await client.queryOne("SELECT count() FROM \(table)", as: Int.self) == 400_010)
        }
    }

    @Test func slowStreamsAreNotCutOff() async throws {
        try await withTable("id UInt64", engine: "MergeTree ORDER BY id") { client, table in
            struct Row: Encodable { let id: Int }
            let rows = AsyncStream<Row> { continuation in
                Task {
                    for id in 0..<1_000 { continuation.yield(Row(id: id)) }
                    for id in 1_000..<1_060 {
                        try? await Task.sleep(for: .milliseconds(50))
                        continuation.yield(Row(id: id))
                    }
                    continuation.finish()
                }
            }
            // The server gives up if nothing comes for 2 s, and the rows take 3 s.
            try await client.insert(into: table, rows, settings: ["receive_timeout": 2])
            #expect(try await client.queryOne("SELECT count() FROM \(table)", as: Int.self) == 1_060)
        }
    }

    @Test func columnNamesAreLookedUpOnce() async throws {
        let log = Mutex<[String]>([])
        var config = serverConfig()
        config.logger = Logger(label: "test") { _ in
            CollectingHandler { line in log.withLock { $0.append(line) } }
        }
        try await withTable("id UInt64, user_name String", engine: "MergeTree ORDER BY id", config: config) { client, table in
            struct Row: Encodable { let id: Int, userName: String }
            for id in 0..<5 { try await client.insert(into: table, [Row(id: id, userName: "a")]) }
            #expect(log.withLock { $0 }.count { $0.contains("DESCRIBE TABLE") } == 1)
            // The table changes behind the back of the client.
            try await client.execute("ALTER TABLE \(table) RENAME COLUMN user_name TO username")
            try await client.insert(into: table, [Row(id: 5, userName: "a")])
            #expect(try await client.queryOne("SELECT countIf(username = 'a') FROM \(table)", as: Int.self) == 6)
        }
    }

    @Test func abortedStreamsStoreNothing() async throws {
        struct Failure: Error {}
        try await withTable("id UInt64", engine: "MergeTree ORDER BY id") { client, table in
            struct Row: Encodable { let id: Int }
            let rows = AsyncThrowingStream<Row, any Error> { continuation in
                for id in 0..<20_000 { continuation.yield(Row(id: id)) }
                continuation.finish(throwing: Failure())
            }
            await #expect(throws: Failure.self) { try await client.insert(into: table, rows) }
            // Servers of version 22 take a broken connection for the end of the data.
            guard !client.server.version.hasPrefix("22.") else { return }
            let count = try await client.queryOne("SELECT count() FROM \(table)", as: Int.self)
            #expect(count == 0)
        }
    }

    @Test func serverStopsAStreamEarly() async throws {
        try await withTable("id UInt64, CONSTRAINT small CHECK id < 2000000", engine: "MergeTree ORDER BY id") { client, table in
            struct Row: Encodable { let id: Int }
            // Endless, so only the error of the server can end it.
            let ids = Mutex(0)
            let rows = AsyncStream<Row> {
                ids.withLock { id in
                    id += 1
                    return Row(id: id)
                }
            }
            await expectError(where: { $0.server?.code == 469 }) { try await client.insert(into: table, rows) }
            try await client.insert(into: table, columns: ["id": [1]])
            try await client.ping()
        }
    }

    @Test func wideTables() async throws {
        let names = (0..<300).map { "c\($0)" }
        try await withTable(names.map { "\($0) UInt32" }.joined(separator: ", ")) { client, table in
            let columns = try names.enumerated().map { try CHColumn($1, .uint32, [$0, $0 + 1]) }
            try await client.insert(into: table, try CHBlock(columns))
            let block = try await client.query("SELECT * FROM \(table)").blocks.first { _ in true }
            #expect(block?.columns.count == 300)
            #expect(try block?.column("c299", as: Int.self) == [299, 300])
        }
    }

    @Test func manyClientsAtOnce() async throws {
        try await withTable("id UInt64") { client, table in
            try await withThrowingTaskGroup(of: Void.self) { group in
                for worker in 0..<6 {
                    group.addTask {
                        let own = try await ClickHouseClient(serverConfig())
                        for batch in 0..<10 {
                            try await own.insert(into: table, columns: ["id": (0..<100).map { worker * 1_000 + batch * 100 + $0 }])
                            _ = try await own.queryOne("SELECT count() FROM \(table)", as: Int.self)
                        }
                        await own.close()
                    }
                }
                try await group.waitForAll()
            }
            #expect(try await client.queryOne("SELECT uniqExact(id) FROM \(table)", as: Int.self) == 6_000)
        }
    }
}

// MARK: - TLS

@Suite(.serialized, .timeLimit(.minutes(1)), .enabled(if: environment["CLICKHOUSE_TLS_PORT"] != nil, "Set CLICKHOUSE_TLS_PORT to run"))
struct TLSTests {
    private func config(_ tls: CHTLS, host: String? = nil) -> CHConfig {
        var config = serverConfig()
        config.hosts = [CHHost(host ?? environment["CLICKHOUSE_TLS_HOST"] ?? "127.0.0.1", port: Int(environment["CLICKHOUSE_TLS_PORT"]!)!)]
        config.tls = tls
        config.connectTimeout = .seconds(3)
        return config
    }

    @Test func verificationCanBeTurnedOff() async throws {
        let client = try await ClickHouseClient(config(CHTLS(verification: .none)))
        #expect(try await client.queryOne("SELECT 1", as: Int.self) == 1)
        await client.close()
    }

    @Test(arguments: ["127.0.0.1", "localhost"]) func trustedAuthorityIsEnough(host: String) async throws {
        let path = try #require(environment["CLICKHOUSE_TLS_CA_PATH"])
        for authorities in [CHTLS.Source.file(path), .pem(try Data(contentsOf: URL(filePath: path)))] {
            let client = try await ClickHouseClient(config(CHTLS(authorities: authorities), host: host))
            try await client.ping()
            await client.close()
        }
    }

    @Test func unknownAuthorityIsRejected() async throws {
        await expectError(where: { if case .tls = $0 { true } else { false } }) { try await ClickHouseClient(config(CHTLS())) }
    }

    @Test(.enabled(if: environment["CLICKHOUSE_TLS_CLIENT_CERT_PATH"] != nil, "Set CLICKHOUSE_TLS_CLIENT_CERT_PATH to run"))
    func clientCertificateIsAccepted() async throws {
        let certificate = try #require(environment["CLICKHOUSE_TLS_CLIENT_CERT_PATH"]), key = try #require(environment["CLICKHOUSE_TLS_CLIENT_KEY_PATH"])
        let sources = [
            CHTLS.ClientCertificate(certificate: .file(certificate), key: .file(key)),
            CHTLS.ClientCertificate(certificate: .pem(try Data(contentsOf: URL(filePath: certificate))), key: .pem(try Data(contentsOf: URL(filePath: key))))
        ]
        for source in sources {
            // This user has no password and is recognized by the certificate alone.
            var config = config(CHTLS(verification: .none, clientCertificate: source))
            config.user = "certificate_user"
            config.password = ""
            let client = try await ClickHouseClient(config)
            #expect(try await client.queryOne("SELECT currentUser()", as: String.self) == "certificate_user")
            await client.close()
            config.tls?.clientCertificate = nil
            await expectError(where: { $0.server != nil }) { try await ClickHouseClient(config) }
        }
    }
}

// MARK: - Restarts

@Suite(.serialized, .timeLimit(.minutes(3)), .enabled(if: environment["CLICKHOUSE_DOCKER_CONTAINER_NAME"] != nil, "Set CLICKHOUSE_DOCKER_CONTAINER_NAME to run"))
struct RestartTests {
    private let container = environment["CLICKHOUSE_DOCKER_CONTAINER_NAME"] ?? ""

    private func docker(_ arguments: String...) throws {
        let process = Process()
        process.executableURL = URL(filePath: "/usr/bin/env")
        process.arguments = ["docker"] + arguments
        process.standardOutput = FileHandle.nullDevice
        try process.run()
        process.waitUntilExit()
        try #require(process.terminationStatus == 0)
    }

    @Test func pausedServerTimesOutAndRecovers() async throws {
        var config = serverConfig()
        config.queryTimeout = .seconds(1)
        let client = try await ClickHouseClient(config)
        try docker("pause", container)
        await expectError(where: \.isTimeout) { try await client.execute("SELECT 1") }
        try docker("unpause", container)
        try await client.execute("SELECT 1")
        await client.close()
    }

    @Test func restartedServerIsReconnected() async throws {
        var config = serverConfig()
        config.connectTimeout = .seconds(60)
        let client = try await ClickHouseClient(config)
        let running = Task { try await client.execute("SELECT sleepEachRow(0.1) FROM numbers(600)", settings: ["max_block_size": 1]) }
        try await Task.sleep(for: .milliseconds(500))
        try docker("restart", container)
        await expectError(where: { _ in true }) { try await running.value }
        #expect(try await client.queryOne("SELECT 1", as: Int.self) == 1)
        await client.close()
    }
}
