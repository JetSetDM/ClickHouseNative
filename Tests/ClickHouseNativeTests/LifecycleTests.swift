import Foundation
import Testing
@testable import ClickHouseNative

/// How the client uses its connection: errors, cancellation, waiting queries and large results.
@Suite(.timeLimit(.minutes(1))) struct LifecycleTests {
    // MARK: Errors

    @Test(arguments: [false, true]) func serverErrorDoesNotDisturbQueuedQueries(useQueryOne: Bool) async throws {
        try await FakeServer.run { server in
            let client = try await server.client(queryTimeout: .seconds(5))
            let failing = Task {
                if useQueryOne { _ = try await client.queryOne("FAIL_A", as: Int.self) } else { try await client.execute("FAIL_A") }
            }
            try await Task.sleep(for: .milliseconds(50))
            let queued = ["OK_B", "OK_C"].map { sql in Task { try await client.execute(sql) } }
            await expectError(where: { $0.server?.code == 60 }) { try await failing.value }
            for task in queued { try await task.value }
            // A clean server exception should keep the existing connection alive.
            #expect(server.connections == 1)
            await client.close()
        }
    }

    @Test func connectionClosedAfterErrorIsReplaced() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            await #expect(throws: CHError.self) { try await client.execute("FAIL_CLOSE") }
            try await client.execute("OK_B")
            #expect(server.connections == 2)
            await client.close()
        }
    }

    @Test func timeoutReplacesTheConnection() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            await expectError(where: \.isTimeout) { try await client.execute("HANG", timeout: .milliseconds(300)) }
            try await client.execute("OK_B")
            #expect(server.connections == 2)
            await client.close()
        }
    }

    @Test func aQueryCanHaveItsOwnTimeout() async throws {
        try await FakeServer.run { server in
            let client = try await server.client(queryTimeout: .milliseconds(50))
            await expectError(where: \.isTimeout) { try await client.execute("OK_B") }
            try await client.execute("OK_B", timeout: .seconds(20))
            await expectError(where: \.isTimeout) { try await client.execute("OK_B") }
            await client.close()
        }
    }

    @Test func closedClientThrows() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            await client.close()
            await client.close()
            await expectError(where: { if case .clientClosed = $0 { true } else { false } }) { try await client.execute("OK_B") }
            #expect(server.connections == 1)
        }
    }

    // MARK: Cancellation

    @Test func cancelledExecuteDoesNotStormReconnects() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            let task = Task { try await client.execute("HANG") }
            try await Task.sleep(for: .milliseconds(200))
            task.cancel()
            let time = await elapsed { await #expect(throws: CancellationError.self) { try await task.value } }
            #expect(time < .seconds(10) && server.connections == 1)
            try await client.execute("OK_B")
            #expect(server.connections == 2)
            await client.close()
        }
    }

    @Test func cancellingAtAnyMomentThrowsCancellation() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            for delay in 0..<40 {
                let task = Task { try await client.execute("OK_B") }
                try await Task.sleep(for: .microseconds(delay * 25))
                task.cancel()
                await #expect(throws: CancellationError.self, "after \(delay * 25) µs") { try await task.value }
            }
            await client.close()
        }
    }

    @Test func queryCancelledWhileQueuedIsNotSent() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            let running = Task { try await client.execute("HOLD") }
            try await eventually("the first query") { server.queries.count == 1 }
            let queued = Task { try await client.execute("OK_C") }
            try await Task.sleep(for: .milliseconds(50))
            queued.cancel()
            // It must not wait for its turn only to give it up: the first query is still running.
            await #expect(throws: CancellationError.self) { try await queued.value }
            server.release()
            try await running.value
            #expect(server.queries == ["HOLD"])
            await client.close()
        }
    }

    @Test func cancelledReadingThrows() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            let task = Task { for try await _ in try await client.query("HANG") {} }
            try await Task.sleep(for: .milliseconds(200))
            task.cancel()
            // A stopped result must not look like a complete one.
            await #expect(throws: CancellationError.self) { try await task.value }
            try await client.execute("OK_B")
            await client.close()
        }
    }

    @Test func cancellingAWaitingResultWakesItsReader() async throws {
        try await FakeServer.run { server in
            let client = try await server.client(queryTimeout: .seconds(20))
            let result = try await client.query("HANG")
            let reading = Task { for try await _ in result {} }
            try await Task.sleep(for: .milliseconds(200))
            result.cancel()
            let time = await elapsed { await #expect(throws: CancellationError.self) { try await reading.value } }
            // Not the 20 s that the query is allowed to take.
            #expect(time < .seconds(5))
            #expect(try await elapsed { try await client.execute("OK_B") } < .seconds(10))
            #expect(server.cancels == 1)
            await client.close()
        }
    }

    @Test func cancelledTaskGetsNoMoreRows() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            let task = Task {
                var rows = 0
                for try await _ in try await client.query("SMALL") {
                    rows += 1
                    if rows == 10 { withUnsafeCurrentTask { $0?.cancel() } }
                    #expect(rows <= 10)
                }
            }
            await #expect(throws: CancellationError.self) { try await task.value }
            await client.close()
        }
    }

    @Test func cancelledResultDropsItsBuffer() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            let result = try await client.query("SMALL")
            var blocks = result.blocks.makeAsyncIterator()
            _ = try await blocks.next()
            // Moves the rest to memory.
            try await client.execute("OK_B")
            result.cancel()
            await #expect(throws: CancellationError.self) { try await blocks.next() }
            await client.close()
        }
    }

    // MARK: Closing

    @Test(arguments: ["BIG", "HANG"]) func closingStopsAResult(sql: String) async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            let result = try await client.query(sql)
            let time = await elapsed { await client.close() }
            #expect(time < .seconds(10))
            #expect(server.sentBlocks < FakeServer.bigResultBlocks, "\(time)")
            await expectError(where: { if case .clientClosed = $0 { true } else { false } }) { for try await _ in result {} }
        }
    }

    @Test func closingWaitsForStatements() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            let running = Task { try await client.execute("HOLD") }
            try await eventually("the query") { server.queries.count == 1 }
            let closing = Task { await client.close() }
            try await Task.sleep(for: .milliseconds(100))
            #expect(server.openConnections == 1)
            server.release()
            try await running.value
            await closing.value
        }
    }

    @Test func connectionClosedWhileIdleIsReplaced() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            try await client.execute("CLOSE_LATER")
            try await Task.sleep(for: .milliseconds(300))
            try await client.execute("OK_B")
            #expect(server.connections == 2)
            await client.close()
        }
    }

    @Test func sessionsEndWithTheirConnection() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            try await client.withSession { session in
                try await session.execute("OK_B")
                try await session.execute("CLOSE_LATER")
                try await Task.sleep(for: .milliseconds(300))
                await expectError(where: { "\($0)".contains("session") }) { try await session.execute("OK_B") }
            }
            // One for the client and one for the session, which did not connect again.
            #expect(server.connections == 2)
            try await client.execute("OK_C")
            await client.close()
        }
    }

    // MARK: Results

    @Test func queryOneStopsAfterTheFirstRow() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            #expect(try await client.queryOne("BIG", as: Int.self) == 7)
            #expect(server.cancels == 1 && server.sentBlocks < FakeServer.bigResultBlocks)
            // One row now, the next one maybe in an hour.
            #expect(try await client.queryOne("TRICKLE", as: Int.self) == 7)
            #expect(server.cancels == 2 && server.connections == 1)
            // A model that does not fit must not cost the connection.
            await #expect(throws: DecodingError.self) { try await client.queryOne("ONE", as: String.self) }
            let before = server.connections
            try await client.execute("OK_B")
            #expect(server.connections == before)
            await client.close()
        }
    }

    @Test func aResultIsReadOnce() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            let result = try await client.query("SMALL")
            #expect(try await result.column("id", as: Int.self).count == 2 * FakeServer.bigBlockRows)
            await expectError(where: { if case .resultAlreadyRead = $0 { true } else { false } }) { try await result.column("id", as: Int.self) }
            await expectError(where: { "\($0)".contains("typo") }) { try await client.query("SMALL").column("typo", as: Int.self) }
            await client.close()
        }
    }

    @Test func slowConsumerPausesTheServer() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            var blocks = 0
            for try await block in try await client.query("BIG").blocks {
                #expect(block.rowCount == FakeServer.bigBlockRows)
                blocks += 1
                if blocks == 1 {
                    try await Task.sleep(for: .seconds(1))
                    #expect(server.sentBlocks < FakeServer.bigResultBlocks)
                }
            }
            #expect(blocks == FakeServer.bigResultBlocks)
            try await client.execute("OK_B")
            #expect(server.connections == 1)
            await client.close()
        }
    }

    @Test func unfinishedResultDoesNotBlockOtherQueries() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            var iterator = try await client.query("BIG").blocks.makeAsyncIterator()
            var blocks = try await iterator.next() == nil ? 0 : 1
            try await client.execute("OK_B")
            while try await iterator.next() != nil { blocks += 1 }
            #expect(blocks == FakeServer.bigResultBlocks && server.connections == 1)
            await client.close()
        }
    }

    @Test func leavingALoopFreesTheClient() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            let stored = try await client.query("BIG")
            for try await _ in stored { break }
            try await client.execute("OK_B")
            // The rest was dropped. A second loop says so instead of finding nothing.
            await expectError(where: { if case .resultAlreadyRead = $0 { true } else { false } }) { try await stored.first { _ in true } }

            let unused = try await client.query("HANG")
            unused.cancel()
            _ = try await client.query("HANG")
            var rows = 0
            for try await _ in try await client.query("SMALL") { rows += 1 }
            #expect(rows == 2 * FakeServer.bigBlockRows)
            await client.close()
        }
    }

    @MainActor @Test func resultsAreReadOnTheMainActor() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            var sum: UInt64 = 0
            for try await row in try await client.query("SMALL") { sum += try row.value("id") }
            #expect(sum == 7 * 2 * UInt64(FakeServer.bigBlockRows))
            #expect(try await client.query("SMALL").column("id", as: Int.self).count == 2 * FakeServer.bigBlockRows)
            await client.close()
        }
    }

    // MARK: Inserting

    @Test(arguments: ["missing_table", "rejecting_table"]) func insertReportsServerErrorImmediately(table: String) async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            let time = await elapsed {
                await expectError(where: { $0.server?.code == 60 }) { try await client.insert(into: table, columns: ["id": [1]]) }
            }
            #expect(time < .seconds(5))
            await client.close()
        }
    }

    @Test func insertRejectsWrongTypesAndClientStaysUsable() async throws {
        try await FakeServer.run { server in
            let client = try await server.client()
            await expectError(where: { "\($0)".contains("Column id") }) { try await client.insert(into: "good_table", columns: ["id": ["12"]]) }
            struct Model: Encodable { let id: Int }
            try await client.insert(into: "good_table", [Model(id: 1), Model(id: 2)])
            try await client.insert(into: "good_table", columns: ["id": [1, 2]])
            // Nothing to insert means nothing to send.
            try await client.insert(into: "good_table", [Model]())
            #expect(server.queries.count == 3 && server.connections == 1)
            await expectError(where: { "\($0)".contains("id") }) { try await client.insert(into: "good_table", columns: ["id": [1], "id": [2]]) }
            await expectError(where: { "\($0)".contains("setting") }) { try await client.execute("OK_B", settings: ["": 1]) }
            #expect(server.packets.last?.contains("INSERT INTO `good_table` (`id`) VALUES") == true)
            await client.close()
        }
    }

    // MARK: Connecting

    @Test func compressionAsksForLZ4UnlessConfiguredOtherwise() async throws {
        try await FakeServer.run { server in
            let compressed = try await server.client(compression: true)
            try await compressed.execute("OK_B")
            try await compressed.execute("OK_B", settings: ["network_compression_method": "NONE"])
            await compressed.close()
            let plain = try await server.client()
            try await plain.execute("OK_B")
            await plain.close()

            let packets = server.packets
            try #require(packets.count == 3)
            #expect(packets[0].contains("network_compression_method") && packets[0].contains("LZ4"))
            #expect(packets[1].contains("NONE") && !packets[1].contains("LZ4"))
            #expect(!packets[2].contains("network_compression_method"))
        }
    }

    @Test func stalledHandshakeTimesOut() async throws {
        // The fake server never answers a TLS handshake.
        try await FakeServer.run { server in
            var config = server.config()
            config.tls = CHTLS(verification: .none)
            config.connectTimeout = .seconds(1)
            let time = await elapsed { await #expect(throws: CHError.self) { try await ClickHouseClient(config) } }
            #expect(time < .seconds(15))
        }
    }

    @Test func badCertificateFilesAreReportedAtOnce() async throws {
        try await FakeServer.run { server in
            var config = server.config()
            config.tls = CHTLS(clientCertificate: .init(certificate: .file("/no/such.crt"), key: .file("/no/such.key")))
            let time = await elapsed {
                await expectError(where: { if case .invalidConfiguration = $0 { true } else { false } }) { try await ClickHouseClient(config) }
            }
            #expect(time < .seconds(10) && server.connections == 0)
        }
    }

    @Test func cancelledConnectingReturnsAtOnce() async throws {
        // Nobody answers at this address, which is reserved for documentation.
        let connecting = Task { try await ClickHouseClient(CHConfig(host: "192.0.2.1", connectTimeout: .seconds(20))) }
        try await Task.sleep(for: .milliseconds(200))
        connecting.cancel()
        let time = await elapsed { await #expect(throws: CancellationError.self) { try await connecting.value } }
        #expect(time < .seconds(10))
    }

    @Test func hopelessHostsAreNotTriedAgain() async throws {
        try await FakeServer.run { server in
            var config = server.config()
            config.password = "wrong"
            await expectError(where: { $0.server?.code == 60 }) { try await ClickHouseClient(config) }
            #expect(server.connections == 1)
        }
    }

    @Test func deadHostsAreSkipped() async throws {
        try await FakeServer.run { server in
            var config = server.config()
            config.hosts.insert(CHHost("127.0.0.1", port: 1), at: 0)
            let client = try await ClickHouseClient(config)
            try await client.ping()
            await client.close()
        }
    }
}
