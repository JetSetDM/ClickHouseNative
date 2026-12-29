import NIOCore
import NIOPosix
import Synchronization
@testable import ClickHouseNative

/// Scripted fake ClickHouse server that dispatches canned responses by matching substrings in the query.
final class FakeServer: Sendable {
    private struct State {
        var connections = 0
        var openConnections = 0
        var mostOpenConnections = 0
        var insertedRows = 0
        var completedInserts = 0
        /// Connections with a query that ends when the test says so.
        var held: [any Channel] = []
        var running = 0
        var mostRunning = 0
        var queries: [String] = []
        var packets: [String] = []
        var sentBlocks = 0
        var cancels = 0
        var port = 0
    }

    static let bigResultBlocks = 80
    static let bigBlockRows = 100_000

    private let state = Mutex(State())
    private let group = MultiThreadedEventLoopGroup(numberOfThreads: 1)

    var connections: Int { state.withLock { $0.connections } }
    var openConnections: Int { state.withLock { $0.openConnections } }
    var mostOpenConnections: Int { state.withLock { $0.mostOpenConnections } }
    var insertedRows: Int { state.withLock { $0.insertedRows } }
    /// Inserts that have got the empty block at the end.
    var completedInserts: Int { state.withLock { $0.completedInserts } }
    var queries: [String] { state.withLock { $0.queries } }
    // Lossy UTF-8 decoding of each raw query packet so tests can grep for setting names.
    var packets: [String] { state.withLock { $0.packets } }
    // Count of data blocks accepted by the socket (used to verify backpressure).
    var sentBlocks: Int { state.withLock { $0.sentBlocks } }
    var port: Int { state.withLock { $0.port } }

    /// Queries that ask to stop a running one.
    var cancels: Int { state.withLock { $0.cancels } }
    /// The largest number of OK_B, OK_C and HOLD queries at the same time.
    var mostRunning: Int { state.withLock { $0.mostRunning } }

    /// Ends all HOLD queries.
    func release() {
        let held = state.withLock { state in
            defer {
                state.running -= state.held.count
                state.held = []
            }
            return state.held
        }
        for channel in held { channel.writeAndFlush(ByteBuffer(bytes: Packets.endOfStream), promise: nil) }
    }

    /// Stops answering: open connections are closed and new ones refused.
    func stop() async {
        try? await group.shutdownGracefully()
    }

    static func run(isolation: isolated (any Actor)? = #isolation, _ body: (FakeServer) async throws -> Void) async throws {
        let server = FakeServer()
        let channel = try await ServerBootstrap(group: server.group)
            .childChannelInitializer { channel in
                channel.eventLoop.makeCompletedFuture {
                    server.state.withLock {
                        $0.connections += 1
                        $0.openConnections += 1
                        $0.mostOpenConnections = max($0.mostOpenConnections, $0.openConnections)
                    }
                    try channel.pipeline.syncOperations.addHandler(Handler(server))
                }
            }
            .bind(host: "127.0.0.1", port: 0).get()
        server.state.withLock { $0.port = channel.localAddress!.port! }
        do {
            try await body(server)
        } catch {
            try? await server.group.shutdownGracefully()
            throw error
        }
        try? await server.group.shutdownGracefully()
    }

    /// With one connection the order of events is easy to predict; tests of the pool ask for more.
    func config(
        queryTimeout: Duration = .seconds(20), compression: Bool = false, settings: CHSettings = [:], connections: Int = 1
    ) -> CHConfig {
        var config = CHConfig(
            host: "127.0.0.1", port: port, compression: compression, settings: settings, connectTimeout: .seconds(3), queryTimeout: queryTimeout
        )
        config.pool.maxConnections = connections
        return config
    }

    func client(
        queryTimeout: Duration = .seconds(20), compression: Bool = false, settings: CHSettings = [:], connections: Int = 1
    ) async throws -> ClickHouseClient {
        try await ClickHouseClient(config(queryTimeout: queryTimeout, compression: compression, settings: settings, connections: connections))
    }

    private func started() {
        state.withLock {
            $0.running += 1
            $0.mostRunning = max($0.mostRunning, $0.running)
        }
    }

    private final class Handler: ChannelInboundHandler {
        typealias InboundIn = ByteBuffer
        typealias OutboundOut = ByteBuffer

        private enum Phase { case hello, addendum, idle, insertData(reply: [UInt8]) }
        private let server: FakeServer
        private var phase = Phase.hello
        private var data = ByteBuffer()
        private var isTrickling = false

        init(_ server: FakeServer) { self.server = server }

        func channelInactive(context: ChannelHandlerContext) {
            server.state.withLock { $0.openConnections -= 1 }
        }

        /// Takes the blocks of an insert and returns true after the last one.
        private func hasAllData() throws -> Bool {
            while data.readableBytes > 2 {
                var rest = data
                rest.moveReaderIndex(forwardBy: 2) // the packet code and an empty table name
                var parser = CHBlockParser(revision: CHProtocol.revision)
                guard let block = try parser.parse(&rest) else { return false }
                data = rest
                if block.columns.isEmpty {
                    server.state.withLock { $0.completedInserts += 1 }
                    return true
                }
                server.state.withLock { $0.insertedRows += block.rowCount }
            }
            return false
        }

        func channelRead(context: ChannelHandlerContext, data: NIOAny) {
            var buffer = unwrapInboundIn(data)
            if case .addendum = phase {
                // An empty quota key. The first query may come in the same read.
                buffer.moveReaderIndex(forwardBy: 1)
                phase = .idle
                if buffer.readableBytes == 0 { return }
            }
            switch phase {
            case .addendum: break
            case .hello:
                phase = .addendum
                let isWelcome = !String(decoding: buffer.readableBytesView, as: UTF8.self).contains("wrong")
                reply(isWelcome ? Packets.hello : Packets.exception, thenClose: !isWelcome, context)
            case .insertData(let bytes):
                self.data.writeBuffer(&buffer)
                do {
                    guard try hasAllData() else { return }
                } catch {
                    // Data that cannot be read must not look like a successful insert.
                    return context.close(promise: nil)
                }
                self.data.clear()
                phase = .idle
                reply(bytes, after: 50, context)
            case .idle where Array(buffer.readableBytesView) == [4]:
                reply(Packets.pong, context)
            case .idle where Array(buffer.readableBytesView) == [3]:
                server.state.withLock { $0.cancels += 1 }
                if isTrickling { reply(Packets.endOfStream, context) }
                isTrickling = false
            case .idle:
                let text = String(decoding: buffer.readableBytesView, as: UTF8.self)
                let known = [
                    "HOLD", "TRICKLE", "FAIL_A", "FAIL_CLOSE", "CLOSE_LATER", "OK_B", "OK_C", "HANG", "BIG", "SMALL", "ONE", "DESCRIBE", "missing_table", "good_table", "rejecting_table"
                ]
                guard let query = known.first(where: { text.contains($0) }) else { return }
                server.state.withLock {
                    $0.queries.append(query)
                    $0.packets.append(text)
                }
                switch query {
                case "FAIL_A": reply(Packets.exception, after: 200, context)
                case "FAIL_CLOSE": reply(Packets.exception, thenClose: true, context)
                case "CLOSE_LATER": reply(Packets.endOfStream, thenClose: true, context)
                case "BIG": sendBlocks(FakeServer.bigResultBlocks, to: context.channel)
                case "SMALL": sendBlocks(2, to: context.channel)
                case "ONE": reply(Packets.oneRow + Packets.endOfStream, context)
                case "OK_B", "OK_C":
                    server.started()
                    context.eventLoop.scheduleTask(in: .milliseconds(300)) { [server] in server.state.withLock { $0.running -= 1 } }
                    reply(Packets.endOfStream, after: 300, context)
                case "HOLD":
                    server.started()
                    server.state.withLock { $0.held.append(context.channel) }
                // One row, and then nothing until somebody asks to stop.
                case "TRICKLE":
                    isTrickling = true
                    reply(Packets.oneRow, context)
                case "missing_table": reply(Packets.exception, context)
                case "good_table":
                    phase = .insertData(reply: Packets.endOfStream)
                    reply(Packets.sampleBlock, context)
                case "rejecting_table":
                    phase = .insertData(reply: Packets.exception)
                    reply(Packets.sampleBlock, context)
                default: break
                }
                // A query ends with an empty block, that is with zeros. A 3 after it is a cancel that came along.
                if buffer.readableBytesView.last == 3 { server.state.withLock { $0.cancels += 1 } }
            }
        }

        private func reply(_ bytes: [UInt8], after milliseconds: Int64 = 0, thenClose: Bool = false, _ context: ChannelHandlerContext) {
            let channel = context.channel
            context.eventLoop.scheduleTask(in: .milliseconds(milliseconds)) {
                channel.writeAndFlush(ByteBuffer(bytes: bytes), promise: nil)
                if thenClose { channel.close(promise: nil) }
            }
        }

        // Chain writes so each block waits for the socket to accept the previous one.
        private func sendBlocks(_ left: Int, to channel: any Channel) {
            Self.sendBlocks(left, to: channel, server, untilCancel: server.cancels + 1)
        }

        private static func sendBlocks(_ left: Int, to channel: any Channel, _ server: FakeServer, untilCancel: Int) {
            guard left > 0, server.cancels < untilCancel else {
                channel.writeAndFlush(ByteBuffer(bytes: Packets.endOfStream), promise: nil)
                return
            }
            channel.writeAndFlush(ByteBuffer(bytes: Packets.bigBlock)).whenSuccess {
                server.state.withLock { $0.sentBlocks += 1 }
                // Lets the event loop read a cancel in between, like a real server does.
                channel.eventLoop.scheduleTask(in: .microseconds(100)) {
                    sendBlocks(left - 1, to: channel, server, untilCancel: untilCancel)
                }
            }
        }
    }

    private enum Packets {
        static let endOfStream: [UInt8] = [5]
        static let pong: [UInt8] = [4]
        static let hello = bytes {
            $0.writeVarInt(0)
            $0.writeString("ClickHouse")
            $0.writeVarInt(25)
            $0.writeVarInt(9)
            $0.writeVarInt(54_480)
            $0.writeString("UTC")
            $0.writeString("fake")
            $0.writeVarInt(3)
        }
        static let exception = bytes {
            $0.writeVarInt(2)
            $0.writeInteger(Int32(60))
            $0.writeString("DB::Exception")
            $0.writeString("no such table")
            $0.writeString("")
            $0.writeInteger(UInt8(0))
        }
        static let bigBlock = data([UInt64](repeating: 7, count: bigBlockRows))
        static let sampleBlock = data([UInt64]())
        static let oneRow = data([UInt64(7)])

        private static func data(_ values: [UInt64]) -> [UInt8] {
            bytes {
                $0.writeVarInt(1)
                $0.writeString("")
                CHBlock(uncheckedColumns: [CHColumn(name: "id", type: .uint64, storage: .uint64(values))], rowCount: values.count)
                    .write(to: &$0, revision: CHProtocol.revision)
            }
        }
    }
}
