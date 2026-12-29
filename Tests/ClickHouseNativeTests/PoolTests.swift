import Foundation
import Logging
import NIOPosix
import Synchronization
import Testing
@testable import ClickHouseNative

/// Several connections in one client.
@Suite(.timeLimit(.minutes(1))) struct PoolTests {
    @Test func queriesRunInParallelUpToTheLimit() async throws {
        try await FakeServer.run { server in
            let client = try await server.client(connections: 3)
            #expect(server.connections == 1)
            try await withThrowingTaskGroup(of: Void.self) { group in
                for _ in 0..<6 { group.addTask { try await client.execute("OK_B") } }
                try await group.waitForAll()
            }
            #expect(server.mostRunning == 3 && server.connections == 3 && server.queries.count == 6)
            // One after another they need only one of them.
            for _ in 0..<3 { try await client.execute("ONE") }
            #expect(server.connections == 3)
            await client.close()
        }
    }

    @Test func aResultDoesNotBlockOtherQueries() async throws {
        try await FakeServer.run { server in
            let client = try await server.client(connections: 2)
            var iterator = try await client.query("BIG").blocks.makeAsyncIterator()
            _ = try await iterator.next()
            try await client.execute("OK_B")
            #expect(server.connections == 2)
            // The rest still waits at the server and not in memory.
            #expect(server.sentBlocks < FakeServer.bigResultBlocks)
            var blocks = 1
            while try await iterator.next() != nil { blocks += 1 }
            #expect(blocks == FakeServer.bigResultBlocks)
            await client.close()
        }
    }

    // MARK: Waiting

    @Test func waitingForAConnectionHasALimit() async throws {
        try await FakeServer.run { server in
            var config = server.config(connections: 2)
            config.pool.waitTimeout = .milliseconds(300)
            let client = try await ClickHouseClient(config)
            let running = (0..<2).map { _ in Task { try await client.execute("HOLD") } }
            try await eventually("both queries") { server.queries.count == 2 }
            // Not a timeout: this query was never sent.
            let time = await elapsed { await expectError(where: { $0.isUnavailable && "\($0)".contains("2") }) { try await client.execute("OK_B") } }
            #expect(time >= .milliseconds(300))

            let cancelled = Task { try await client.execute("OK_B") }
            try await Task.sleep(for: .milliseconds(50))
            cancelled.cancel()
            await #expect(throws: (any Error).self) { try await cancelled.value }
            #expect(server.queries == ["HOLD", "HOLD"])
            server.release()
            for task in running { try await task.value }
            try await client.execute("OK_B")
            await client.close()
        }
    }

    @Test func brokenConnectionsPassTheirPlaceOn() async throws {
        try await FakeServer.run { server in
            let client = try await server.client(connections: 1)
            let failing = Task { try await client.execute("FAIL_CLOSE") }
            let waiting = (0..<5).map { _ in Task { try await client.execute("ONE") } }
            await #expect(throws: CHError.self) { try await failing.value }
            for task in waiting { try await task.value }
            #expect(server.connections <= 3)
            await client.close()
        }
    }

    @Test(arguments: [1, 3]) func nestedQueriesDoNotLockUpThePool(connections: Int) async throws {
        try await FakeServer.run { server in
            let client = try await server.client(connections: connections)
            // Every loop holds a connection and needs another one. All start before the first nested query.
            try await withThrowingTaskGroup(of: Int.self) { group in
                for _ in 0..<connections {
                    group.addTask {
                        var rows = 0
                        for try await block in try await client.query("SMALL").blocks {
                            try await eventually("all loops") { server.queries.count { $0 == "SMALL" } == connections }
                            let one = try await client.queryOne("ONE", as: Int.self)
                            #expect(one == 7)
                            rows += block.rowCount
                        }
                        return rows
                    }
                }
                for try await rows in group { #expect(rows == 2 * FakeServer.bigBlockRows) }
            }
            #expect(server.mostOpenConnections <= connections && client.pool.buffer.count == 0)
            await client.close()
        }
    }

    @Test func bufferedResultsHaveALimit() async throws {
        try await FakeServer.run { server in
            var config = server.config(connections: 1)
            config.pool.maxBufferedBytes = 2 << 20
            let client = try await ClickHouseClient(config)
            var iterator = try await client.query("BIG").blocks.makeAsyncIterator()
            var blocks = try await iterator.next() == nil ? 0 : 1
            let waiting = Task { try await client.execute("ONE") }
            try await eventually("a full buffer") { client.pool.buffer.count >= 2 << 20 }
            try await Task.sleep(for: .milliseconds(200))
            // The limit and one block more. What the socket and the queue hold comes on top at the server.
            #expect(client.pool.buffer.count < 4 << 20 && server.sentBlocks < FakeServer.bigResultBlocks)
            waiting.cancel()
            await #expect(throws: CancellationError.self) { try await waiting.value }
            // The result itself is complete.
            while try await iterator.next() != nil { blocks += 1 }
            #expect(blocks == FakeServer.bigResultBlocks && client.pool.buffer.count == 0)
            await client.close()
        }
    }

    @Test func bufferingStopsWhenNobodyWaits() async throws {
        try await FakeServer.run { server in
            var config = server.config(connections: 1)
            config.pool.waitTimeout = .milliseconds(1)
            let client = try await ClickHouseClient(config)
            let result = try await client.query("BIG")
            await expectError(where: \.isUnavailable) { try await client.execute("ONE") }
            try await Task.sleep(for: .milliseconds(300))
            #expect(server.sentBlocks < FakeServer.bigResultBlocks)
            result.cancel()
            try await eventually("an empty buffer") { client.pool.buffer.count == 0 }
            await client.close()
        }
    }

    // MARK: Idle connections

    @Test func idleConnectionsAreClosed() async throws {
        try await FakeServer.run { server in
            var config = server.config(connections: 4)
            config.pool.maxIdleTime = .milliseconds(300)
            let client = try await ClickHouseClient(config)
            try await withThrowingTaskGroup(of: Void.self) { group in
                for _ in 0..<4 { group.addTask { try await client.execute("OK_B") } }
                try await group.waitForAll()
            }
            try await eventually("all connections to be closed") { server.openConnections == 0 }
            try await client.execute("ONE")
            await client.close()
        }
    }

    @Test func idleSessionsLive() async throws {
        try await FakeServer.run { server in
            var config = server.config(connections: 1)
            config.pool.maxIdleTime = .milliseconds(100)
            let client = try await ClickHouseClient(config)
            try await client.withSession { session in
                try await session.execute("ONE")
                try await Task.sleep(for: .milliseconds(500))
                try await session.execute("ONE")
            }
            await client.close()
        }
    }

    // MARK: Closing

    @Test func closingWaitsForStatementsAndRefusesTheRest() async throws {
        try await FakeServer.run { server in
            let client = try await server.client(connections: 2)
            let running = (0..<2).map { _ in Task { try await client.execute("HOLD") } }
            try await eventually("both queries") { server.queries.count == 2 }
            let waiting = Task { try await client.execute("OK_C") }
            try await Task.sleep(for: .milliseconds(50))
            let closing = (0..<2).map { _ in Task { await client.close() } }
            await expectError(where: \.isClientClosed) { try await waiting.value }
            #expect(server.openConnections == 2)
            server.release()
            for task in running { try await task.value }
            for task in closing { await task.value }
            #expect(server.queries == ["HOLD", "HOLD"])
            await expectError(where: \.isClientClosed) { try await client.withSession { try await $0.execute("ONE") } }
            try await eventually("all connections to be closed") { server.openConnections == 0 }
        }
    }

    @Test func closingDoesNotWaitForAServerThatIsGone() async throws {
        try await FakeServer.run { server in
            var config = server.config(connections: 2)
            config.connectTimeout = .seconds(30)
            let client = try await ClickHouseClient(config)
            await server.stop()
            // Until the client has noticed, a query fails at once and does not connect.
            try await Task.sleep(for: .milliseconds(300))
            let query = Task { try await client.execute("ONE") }
            try await Task.sleep(for: .milliseconds(500))
            #expect(await elapsed { await client.close() } < .seconds(10))
            await expectError(where: \.isClientClosed) { try await query.value }
        }
    }

    @Test func aForgottenClientClosesItsConnections() async throws {
        try await FakeServer.run { server in
            do {
                let client = try await server.client(connections: 2)
                try await client.execute("ONE")
            }
            try await eventually("the connection to be closed") { server.openConnections == 0 }
            #expect(server.connections == 1)
        }
    }

    @Test func manyTasksShareAFewConnections() async throws {
        try await FakeServer.run { server in
            let client = try await server.client(connections: 4)
            try await withThrowingTaskGroup(of: Void.self) { group in
                for number in 0..<400 {
                    group.addTask {
                        switch number % 4 {
                        case 0: await #expect(throws: CHError.self) { try await client.execute("FAIL_CLOSE") }
                        case 1:
                            let task = Task { try await client.execute("ONE") }
                            if number % 8 == 1 { task.cancel() }
                            _ = await task.result
                        case 2:
                            let id = try await client.queryOne("ONE", as: Int.self)
                            #expect(id == 7)
                        default:
                            let ids = try await client.query("ONE").column("id", as: Int.self)
                            #expect(ids == [7])
                        }
                    }
                }
                try await group.waitForAll()
            }
            #expect(server.mostOpenConnections <= 4)
            await client.close()
            try await eventually("all connections to be closed") { server.openConnections == 0 }
        }
    }

    // MARK: Configuration

    @Test func wrongOptionsAreErrors() async throws {
        func isWrong(_ error: CHError) -> Bool { if case .invalidConfiguration = error { true } else { false } }
        await expectError(where: isWrong) {
            var config = CHConfig(host: "127.0.0.1")
            config.pool.maxConnections = 0
            return try await ClickHouseClient(config)
        }
        await expectError(where: isWrong) { try await ClickHouseClient(CHConfig(hosts: [])) }
    }

    @Test func ownEventLoopsAreUsed() async throws {
        try await FakeServer.run { server in
            let group = MultiThreadedEventLoopGroup(numberOfThreads: 1)
            var config = server.config(connections: 2)
            config.eventLoopGroup = group
            let client = try await ClickHouseClient(config)
            try await client.execute("ONE")
            await client.close()
            // Fails or hangs if a connection is left on it.
            try await group.shutdownGracefully()
        }
    }

    @Test func sessionsUseAllHosts() async throws {
        try await FakeServer.run { first in
            try await FakeServer.run { second in
                var config = first.config(connections: 1)
                config.hosts = [CHHost("127.0.0.1", port: first.port), CHHost("127.0.0.1", port: second.port)]
                let client = try await ClickHouseClient(config)
                // The odds that all of them pick the same host are one to a billion.
                for _ in 0..<30 { try await client.withSession { try await $0.execute("ONE") } }
                #expect(first.connections > 1 && second.connections > 1)
                await client.close()
            }
        }
    }

    @Test func statementsForASessionAreRefused() async throws {
        try await FakeServer.run { server in
            let client = try await server.client(connections: 2)
            func needsSession(_ error: CHError) -> Bool { if case .needsSession = error { "\(error)".contains("withSession") } else { false } }
            await expectError(where: needsSession) { try await client.execute("SET max_threads = 1 -- ONE") }
            await expectError(where: needsSession) { try await client.query("USE ONE") }
            #expect(server.queries.isEmpty)
            try await client.withSession { try await $0.execute("SET max_threads = 1 -- ONE") }
            #expect(server.queries == ["ONE"])
            await client.close()
        }
    }

    // MARK: Streaming

    private struct Row: Encodable {
        let id: Int
    }

    @Test func streamedInsertsSendBatches() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            let rows = AsyncStream { continuation in
                for id in 0..<100_000 { continuation.yield(Row(id: id)) }
                continuation.finish()
            }
            try await client.insert(into: "good_table", rows)
            #expect(server.insertedRows == 100_000)
            // An empty sequence sends nothing.
            try await client.insert(into: "good_table", AsyncStream<Row> { $0.finish() })
            #expect(server.queries.count == 1 && server.connections == 1)
            await client.close()
        }
    }

    @Test func slowRowsDoNotWaitForAFullBatch() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            let (rows, continuation) = AsyncStream<Row>.makeStream()
            let insert = Task { try await client.insert(into: "good_table", rows) }
            let feeding = Task {
                for id in 0... {
                    continuation.yield(Row(id: id))
                    try await Task.sleep(for: .milliseconds(100))
                }
            }
            // Far fewer than the 1000 of a full batch, and the sequence has not ended.
            try await eventually("the second batch") { server.insertedRows >= 15 }
            feeding.cancel()
            continuation.finish()
            try await insert.value
            await client.close()
        }
    }

    @Test func largeRowsMakeSmallBatches() async throws {
        struct Document: Encodable {
            let id: Int
            let text: String
            let parts: [String]
        }
        let collector = CHRowCollector()
        for id in 0..<10 { try collector.append(Document(id: id, text: String(repeating: "a", count: 1_000), parts: ["bcd", "e"])) }
        #expect(collector.byteCount >= 10_000 && collector.byteCount < 11_000)
        collector.removeRows()
        #expect(collector.byteCount == 0)
    }

    @Test func closingStopsStreams() async throws {
        try await FakeServer.run { server in
            let client = try await server.client(connections: 2)
            let (rows, continuation) = AsyncStream<Row>.makeStream()
            for id in 0..<2_000 { continuation.yield(Row(id: id)) }
            let insert = Task { try await client.insert(into: "good_table", rows) }
            try await eventually("the first batch") { server.insertedRows >= 1_000 }
            // The sequence is silent now, and nobody knows whether it goes on.
            #expect(await elapsed { await client.close() } < .seconds(10))
            continuation.yield(Row(id: 0))
            continuation.finish()
            await expectError(where: \.isClientClosed) { try await insert.value }
            #expect(server.completedInserts == 0)
        }
    }

    @Test func brokenSequencesDoNotCompleteAnInsert() async throws {
        struct Failure: Error {}
        try await FakeServer.run { server in
            let log = Mutex<[String]>([])
            var config = server.config()
            config.logger = Logger(label: "test") { _ in
                CollectingHandler { line in log.withLock { $0.append(line) } }
            }
            let client = try await ClickHouseClient(config)
            func rows(_ end: @escaping @Sendable (AsyncThrowingStream<Row, any Error>.Continuation) -> Void) -> AsyncThrowingStream<Row, any Error> {
                AsyncThrowingStream { continuation in
                    for id in 0..<5_000 { continuation.yield(Row(id: id)) }
                    end(continuation)
                }
            }
            await #expect(throws: Failure.self) { try await client.insert(into: "good_table", rows { $0.finish(throwing: Failure()) }) }
            // The connection had to be closed to drop the rows.
            #expect(server.completedInserts == 0)
            // An error of the source that looks like one of the table must not start the insert again.
            let error = CHServerError(code: 16, name: "", message: "from the source", stackTrace: "", causes: [])
            await expectError(where: { "\($0)".contains("from the source") }) {
                try await client.insert(into: "good_table", rows { $0.finish(throwing: CHError.server(error)) })
            }
            #expect(!log.withLock { $0 }.contains { $0.contains("DESCRIBE") })
            // This sequence never ends on its own. When the task is cancelled, it just returns nil.
            let endless = rows { _ in }
            let task = Task { try await client.insert(into: "good_table", endless) }
            try await Task.sleep(for: .milliseconds(200))
            task.cancel()
            await #expect(throws: CancellationError.self) { try await task.value }
            #expect(server.completedInserts == 0)
            try await client.insert(into: "good_table", [Row(id: 1)])
            #expect(server.completedInserts == 1)
            await client.close()
        }
    }

    @Test func laterRowsCannotAddColumns() async throws {
        struct Uneven: Encodable {
            enum CodingKeys: CodingKey { case id, extra }
            let id: Int

            func encode(to encoder: any Encoder) throws {
                var container = encoder.container(keyedBy: CodingKeys.self)
                try container.encode(id, forKey: .id)
                if id >= 1_500 { try container.encode(id, forKey: .extra) }
            }
        }
        try await FakeServer.run { server in
            let client = try await server.client()
            let rows = AsyncStream { continuation in
                for id in 0..<3_000 { continuation.yield(Uneven(id: id)) }
                continuation.finish()
            }
            await expectError(where: { "\($0)".contains("extra") }) { try await client.insert(into: "good_table", rows) }
            #expect(server.completedInserts == 0)
            await client.close()
        }
    }

    // MARK: Logging

    @Test func logsHaveQueriesButNoSecrets() async throws {
        try await FakeServer.run { server in
            let log = Mutex<[String]>([])
            var config = server.config(connections: 1)
            config.password = "secret-password"
            config.logger = Logger(label: "test") { _ in
                CollectingHandler { line in log.withLock { $0.append(line) } }
            }
            #expect(!"\(config)".contains("secret") && !String(reflecting: config).contains("secret"))
            var dumped = ""
            dump(config, to: &dumped)
            #expect(!dumped.contains("secret") && dumped.contains("127.0.0.1"))

            let client = try await ClickHouseClient(config)
            try await client.execute("ONE {a:String}", parameters: ["a": "secret-value"], id: "query-1")
            await #expect(throws: CHError.self) { try await client.execute("FAIL_A", id: "query-2") }
            // A value in the second batch does not fit. The error names it, but the log must not.
            let rows = AsyncStream { continuation in
                for id in 0..<2_000 { continuation.yield(Row(id: id == 1_500 ? -424_242 : id)) }
                continuation.finish()
            }
            await expectError(where: { "\($0)".contains("-424242") }) { try await client.insert(into: "good_table", rows, id: "query-3") }
            await client.close()
            let lines = log.withLock { $0 }
            #expect(lines.contains { $0.contains("Connected") && $0.contains("25.9.3") && $0.contains("\(server.port)") })
            #expect(lines.contains { $0.contains("Query finished") && $0.contains("query-1") && $0.contains("duration") })
            #expect(lines.contains { $0.contains("Query failed") && $0.contains("query-2") && $0.contains("60") })
            #expect(lines.contains { $0.hasPrefix("trace") && $0.contains("ONE {a:String}") })
            #expect(lines.contains { $0.contains("Query aborted") && $0.contains("query-3") })
            #expect(!lines.contains { $0.contains("secret") || $0.contains("424242") }, "\(lines)")
        }
    }
}
