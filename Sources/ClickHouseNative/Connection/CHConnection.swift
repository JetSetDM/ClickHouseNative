import Foundation
import Logging
import NIOCore
import NIOPosix
import NIOSSL
import Synchronization

/// One connection to a server. Runs one query at a time; `CHPool` takes care of that.
final class CHConnection: Sendable {
    let server: CHServerInfo

    private let config: CHConfig
    private let format: CHFormat
    private let logger: Logger?
    private let channel: any Channel
    private let responses: CHResponseQueue
    private let isClosed = Atomic(false)
    /// True when the last query has been answered completely.
    private let hasFinished = Atomic(true)
    /// For the log.
    private let lastQuery = Mutex<(id: String, start: ContinuousClock.Instant)?>(nil)
    /// `queryTimeout` or what the current query wants instead.
    private let timeout: Mutex<Duration?>
    /// How long a query may take to stop before the connection is given up.
    private let patience: Duration

    private init(
        server: CHServerInfo, config: CHConfig, patience: Duration, logger: Logger?, channel: any Channel, responses: CHResponseQueue
    ) {
        self.server = server
        self.config = config
        self.format = CHFormat(revision: server.revision, isCompressed: config.compression)
        timeout = Mutex(config.queryTimeout)
        self.patience = patience
        self.logger = logger
        self.channel = channel
        self.responses = responses
    }

    // MARK: Connecting

    /// - Parameter deadline: Applies to the TCP connection, the TLS handshake and the login together.
    static func connect(
        to host: CHHost, _ config: CHConfig, deadline: ContinuousClock.Instant, patience: Duration
    ) async throws -> CHConnection {
        let port = config.port(of: host)
        let tls = try config.tls.map { try makeTLS($0) }
        var logger = config.logger
        logger?[metadataKey: "host"] = "\(host.name):\(port)"
        do {
            let connecting = try bootstrap(config, timeout: deadline - .now)
                .channelInitializer { channel in
                    // With several addresses NIO tries them in parallel, so everything here belongs to one attempt.
                    channel.eventLoop.makeCompletedFuture {
                        let pipeline = channel.pipeline.syncOperations
                        if let tls {
                            // NIOSSL checks IP addresses against the certificate on its own.
                            let name = CHIPAddress.isAddress(host.name) ? nil : host.name
                            try pipeline.addHandler(NIOSSLClientHandler(context: tls, serverHostname: name))
                        }
                        try pipeline.addHandler(ByteToMessageHandler(CHMessageDecoder(isCompressed: config.compression)))
                        try pipeline.addHandler(MessageToByteHandler(CHMessageEncoder()))
                        try pipeline.addHandler(CHResponseHandler(queue: CHResponseQueue(channel: channel)))
                    }
                }
                .connect(host: host.name, port: port)
            let channel = try await connecting.cancellable { late in late.close(promise: nil) }
            do {
                let responses = try await channel.eventLoop.submit {
                    try channel.pipeline.syncOperations.handler(type: CHResponseHandler.self).queue
                }.get()
                // Don't await the write: it blocks on the TLS handshake, which can stall.
                // Any write or handshake failure closes the channel and surfaces through the queue.
                channel.writeAndFlush(CHRequest.hello(config), promise: nil)
                let server = try await login(responses, timeout: max(deadline - .now, .zero))
                if server.revision >= CHProtocol.addendum { channel.writeAndFlush(CHRequest.addendum, promise: nil) }
                logger?.debug("Connected to ClickHouse", metadata: ["version": "\(server.version)", "server": "\(server.name)"])
                return CHConnection(
                    server: server, config: config, patience: patience, logger: logger, channel: channel, responses: responses
                )
            } catch {
                channel.close(promise: nil)
                throw error
            }
        } catch {
            throw describe(error, "connecting to \(host.name):\(port)")
        }
    }

    private static func bootstrap(_ config: CHConfig, timeout: Duration) throws -> ClientBootstrap {
        typealias Value = ChannelOptions.Types.SocketOption.Value
        let keepAlive: Value = config.socket.keepAlive ? 1 : 0
        guard var bootstrap = ClientBootstrap(validatingGroup: config.eventLoops) else {
            throw CHError.invalidConfiguration("eventLoopGroup must be a MultiThreadedEventLoopGroup or one of its event loops")
        }
        bootstrap = bootstrap
            .connectTimeout(TimeAmount(timeout))
            .channelOption(ChannelOptions.socketOption(.so_keepalive), value: keepAlive)
        if let size = config.socket.sendBuffer {
            bootstrap = bootstrap.channelOption(ChannelOptions.socketOption(.so_sndbuf), value: Value(clamping: size))
        }
        if let size = config.socket.receiveBuffer {
            bootstrap = bootstrap.channelOption(ChannelOptions.socketOption(.so_rcvbuf), value: Value(clamping: size))
        }
        return bootstrap
    }

    private static func makeTLS(_ tls: CHTLS) throws -> NIOSSLContext {
        func certificates(_ source: CHTLS.Source) throws -> [NIOSSLCertificate] {
            switch source {
            case .file(let path): return try NIOSSLCertificate.fromPEMFile(path)
            case .pem(let data): return try NIOSSLCertificate.fromPEMBytes([UInt8](data))
            }
        }
        do {
            var result = TLSConfiguration.makeClientConfiguration()
            if tls.verification == .none { result.certificateVerification = .none }
            if let authorities = tls.authorities { result.trustRoots = .certificates(try certificates(authorities)) }
            if let client = tls.clientCertificate {
                result.certificateChain = try certificates(client.certificate).map { .certificate($0) }
                switch client.key {
                case .file(let path): result.privateKey = .privateKey(try NIOSSLPrivateKey(file: path, format: .pem))
                case .pem(let data): result.privateKey = .privateKey(try NIOSSLPrivateKey(bytes: [UInt8](data), format: .pem))
                }
            }
            return try NIOSSLContext(configuration: result)
        } catch {
            throw CHError.invalidConfiguration("Cannot set up TLS: \(error)")
        }
    }

    private static func login(_ responses: CHResponseQueue, timeout: Duration) async throws -> CHServerInfo {
        switch try await responses.next(timeout: timeout, "the login") {
        case .hello(let server): return server
        case .exception(let error): throw CHError.server(error)
        case nil: throw CHError.connection("The server closed the connection during the login")
        case let other?: throw CHError.malformedData("Expected a greeting, got \(other)")
        }
    }

    // MARK: Queries

    func send(_ statement: CHStatement) async throws {
        var settings = config.settings.merging(statement.settings) { _, new in new }
        // Newer servers default to ZSTD, which we don't decode.
        if config.compression, settings["network_compression_method"] == nil {
            settings["network_compression_method"] = "LZ4"
        }
        // An empty name ends the list of settings in the protocol, and the rest would be taken for the query.
        guard settings[""] == nil else { throw CHError.invalidValue("A setting has an empty name") }
        if !statement.parameters.isEmpty, format.revision < CHProtocol.parameters {
            throw CHError.unsupported("Query parameters need ClickHouse 22.8 or newer, this server is \(server.version)")
        }
        let (sql, parameters) = try CHEncodedParameter.encode(
            statement.parameters, for: statement.sql, avoidsSettings: server.isBefore26_9
        )
        // The first write starts at once and cannot be taken back.
        try Task.checkCancellation()
        timeout.withLock { $0 = statement.timeout ?? config.queryTimeout }
        let id = statement.id ?? UUID().uuidString
        lastQuery.withLock { $0 = (id, .now) }
        logger?.trace("Sending a query", metadata: ["query_id": "\(id)", "sql": "\(sql)"])
        hasFinished.store(false, ordering: .relaxed)
        try await write(.query(CHQuery(
            id: id, text: sql, parameters: parameters, settings: settings, clientName: config.clientName, format: format
        )))
    }

    /// Returns the next response, or nil if the connection was closed. Waits as long as the query allows.
    func receive() async throws -> CHResponse? {
        do {
            let response = try await responses.next(timeout: timeout.withLock { $0 }, "a response")
            note(response)
            return response
        } catch {
            if case .timeout? = error as? CHError { channel.close(promise: nil) }
            throw Self.describe(error, "reading a response")
        }
    }

    private func note(_ response: CHResponse?) {
        switch response {
        case .endOfStream: logEnd("Query finished")
        case .exception(let error):
            logEnd("Query failed", ["code": "\(error.code)", "error": "\(error.name)"])
            // UNKNOWN_SETTING. The server would not even answer a ping, and finding that out takes seconds.
            if error.code == 115, server.isBefore26_9 { return }
        case .pong: break
        default: return
        }
        hasFinished.store(true, ordering: .relaxed)
    }

    private func logEnd(_ message: Logger.Message, _ details: Logger.Metadata = [:]) {
        guard let logger, let (id, start) = lastQuery.withLock({ $0.take() }) else { return }
        logger.debug(message, metadata: details.merging(["query_id": "\(id)", "duration": "\(ContinuousClock.now - start)"]) { $1 })
    }

    /// True when the connection is open and ready for a new query.
    var isIdle: Bool { isOpen && hasFinished.load(ordering: .relaxed) }
    private var isOpen: Bool { !isClosed.load(ordering: .relaxed) && channel.isActive }

    /// Runs an INSERT. The server answers it with the columns it expects. `nextBlock` turns them into data and returns nil
    /// at the end.
    func insert(_ statement: CHStatement, _ nextBlock: (_ sample: CHBlock) async throws -> CHBlock?) async throws {
        try await send(statement)
        let sample = try await receiveSample()
        var hasSentData = false
        do {
            while let block = try await nextBlock(sample) {
                // One part at a time is encoded, so the memory needed does not grow with the size of the insert.
                for part in block.parts() {
                    hasSentData = true
                    try await writeData(part)
                }
            }
            // Many sequences just end when their task is cancelled. That must not complete the insert.
            try Task.checkCancellation()
        } catch {
            // Without data the INSERT can be finished with zero rows to keep the connection. Otherwise closing the
            // connection is the only way to tell the server that the rest is not coming.
            if !hasSentData {
                try? await write(.data(.empty, format))
                _ = try? await drain(for: .seconds(10))
            }
            throw error
        }
        try await writeData(.empty)
        while let response = try await receive() {
            switch response {
            case .endOfStream: return
            // An exception ends the response, there is no end-of-stream after it.
            case .exception(let error): throw CHError.server(error)
            default: continue
            }
        }
        throw CHError.connection("The server closed the connection during an INSERT")
    }

    /// Sends a part of an insert. If the server has given up in the meantime, throws its reason.
    private func writeData(_ block: CHBlock) async throws {
        do {
            try await write(.data(block, format))
        } catch {
            try Task.checkCancellation()
            // The reason is more useful than the news that the connection is gone.
            try throwEarlyError()
            throw error
        }
        guard block.rowCount > 0 else { return }
        do {
            try throwEarlyError()
        } catch {
            // The server reads on until the end of the data. After that the connection can be used again.
            try? await write(.data(.empty, format))
            throw error
        }
    }

    private func throwEarlyError() throws {
        while let response = responses.takeBuffered() {
            note(response)
            if case .exception(let error) = response { throw CHError.server(error) }
        }
    }

    private func receiveSample() async throws -> CHBlock {
        while let response = try await receive() {
            switch response {
            case .data(let block): return block
            case .exception(let error): throw CHError.server(error)
            case .endOfStream: throw CHError.invalidValue("The query is not an INSERT that accepts data")
            default: continue
            }
        }
        throw CHError.connection("The server closed the connection during an INSERT")
    }

    /// Tells the server to stop the running query. The rest of the response still has to be drained.
    func cancel() async throws {
        try await write(.cancel)
    }

    /// Gives a query that has delivered enough a moment to end by itself and stops it otherwise.
    func finish() async throws {
        let deadline = ContinuousClock.now + .milliseconds(100)
        while !isIdle {
            let left = deadline - .now
            guard left > .zero, let response = try await next(within: left) else { break }
            note(response)
            if case .exception(let error) = response { throw CHError.server(error) }
            if case .data(let block) = response, block.rowCount > 0 { break }
        }
        guard !isIdle else { return }
        try await cancel()
        _ = try await drain()
    }

    /// Returns nil if nothing comes in time or if the connection is closed.
    private func next(within time: Duration) async throws -> CHResponse? {
        do {
            return try await responses.next(timeout: time, "a response")
        } catch CHError.timeout {
            return nil
        }
    }

    /// Discards packets until the current response ends. Returns false on timeout or close; do not reuse the
    /// connection in that case.
    func drain(for time: Duration? = nil) async throws -> Bool {
        let deadline = ContinuousClock.now + (time ?? patience)
        while !isIdle {
            let left = deadline - .now
            guard left > .zero, let response = try await next(within: left) else { return false }
            note(response)
        }
        return true
    }

    /// Verifies the connection is still alive and clean by sending a ping and expecting a pong.
    func ping(timeout: Duration) async throws -> Bool {
        hasFinished.store(false, ordering: .relaxed)
        try await write(.ping)
        let response = try await responses.next(timeout: timeout, "a pong")
        guard case .pong = response else { return false }
        note(response)
        return true
    }

    func close() async {
        abandon()
        try? await channel.closeFuture.get()
    }

    /// Closes the connection without waiting for it.
    func abandon() {
        guard !isClosed.exchange(true, ordering: .relaxed) else { return }
        logger?.debug("Closing the connection")
        channel.close(promise: nil)
    }

    /// Tells the log why a query has no regular end.
    func logFailure(_ error: any Error) {
        // Other errors may quote values, which have no place in a log.
        let text = switch error as? CHError {
        case .timeout(let text), .connection(let text), .unavailable(let text), .tls(let text): text
        default: error is CancellationError ? "Cancelled" : "\(type(of: error))"
        }
        logEnd("Query aborted", ["error": "\(text)"])
    }

    // MARK: Output

    /// Fails if the server accepts no data for the time that the query allows.
    private func write(_ request: CHRequest) async throws {
        let timeout = timeout.withLock { $0 }
        guard isOpen else { throw CHError.connection("The connection is closed") }
        // Encoding is done here, because an error inside the NIO pipeline would close the channel.
        for bytes in try request.encoded() {
            let written = channel.eventLoop.flatSubmit { [channel] in
                // Everything runs on the event loop, so the timer cannot close a channel whose write has succeeded.
                let timer = timeout.map { timeout in
                    channel.eventLoop.scheduleTask(in: TimeAmount(timeout)) { channel.close(promise: nil) }
                }
                let start = ContinuousClock.now
                let result = channel.writeAndFlush(CHRequest.encodedBytes(bytes))
                result.whenComplete { _ in timer?.cancel() }
                return result.flatMapErrorThrowing { error in
                    if let timeout, .now - start >= timeout {
                        throw CHError.timeout("Timed out after \(timeout) sending data")
                    }
                    throw error
                }
            }
            do {
                try await withTaskCancellationHandler {
                    try await written.get()
                } onCancel: {
                    // A write cannot be withdrawn, so the connection has to go.
                    channel.close(promise: nil)
                }
                // The write may still have succeeded, but the channel is closed by now.
                try Task.checkCancellation()
            } catch {
                try Task.checkCancellation()
                throw Self.describe(error, "sending data")
            }
        }
    }

    /// Turns errors of the network stack into `CHError`.
    private static func describe(_ error: any Error, _ action: String) -> any Error {
        if error is CHError || error is CancellationError { return error }
        if case .connectTimeout? = error as? ChannelError { return CHError.timeout("Timed out \(action)") }
        if error is NIOSSLError || error is NIOSSLExtraError || error is BoringSSLError {
            return CHError.tls("TLS error \(action): \(error)")
        }
        return CHError.connection("Error \(action): \(error)")
    }
}

extension EventLoopFuture where Value: Sendable {
    /// Unlike `get()`, returns as soon as the task is cancelled. A value that comes later goes to `discard`.
    fileprivate func cancellable(discard: @escaping @Sendable (Value) -> Void) async throws -> Value {
        let promise = CHPromise<Value>()
        whenComplete { result in
            if !promise.settle(result), case .success(let value) = result { discard(value) }
        }
        return try await promise.value()
    }
}

extension CHIPAddress {
    static func isAddress(_ text: String) -> Bool {
        v4(text) != nil || v6(text) != nil
    }
}
