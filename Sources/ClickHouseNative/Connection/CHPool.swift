import NIOCore
import Synchronization

/// The connections of a client. Queries borrow them with `lease` and give them back with `release`.
final class CHPool: Sendable {
    /// After this time without use a connection is checked before the next query. Firewalls and load balancers forget
    /// idle connections without telling anybody, and a query would find out only by its timeout.
    private static let trustedIdleTime = Duration.seconds(30)

    private struct Idle {
        let connection: CHConnection
        let since: ContinuousClock.Instant
        /// Set after a query that failed: the server may have dropped the connection or left unread data.
        let needsCheck: Bool
    }

    private struct State {
        /// The connection used last is at the end and is taken first, so that surplus ones grow old.
        var idle: [Idle] = []
        /// Connections that are in use or being opened.
        var active = 0
        /// Queries waiting for a connection. nil allows them to open one.
        var waiters = CircularBuffer<CHPromise<Idle?>>()
        /// The results being read, by connection.
        var results: [ObjectIdentifier: any CHOpenResult] = [:]
        /// The connections of streamed inserts, which may never end on their own.
        var streams: [ObjectIdentifier: CHConnection] = [:]
        /// Connections of streams that `close` has shut down. They are not counted as active anymore.
        var abandoned: Set<ObjectIdentifier> = []
        var connecting: [UInt64: Task<CHConnection, any Error>] = [:]
        var nextID: UInt64 = 0
        /// Settled when the last connection of a closed pool is back.
        var closers: [CHPromise<Void>] = []
        var isClosed = false
        var hasTimer = false
        var nextHost: Int
        var server: CHServerInfo?

        mutating func settleClosers() {
            guard isClosed, active == 0 else { return }
            for closer in closers { closer.settle(.success(())) }
            closers = []
        }
    }

    /// A session has one connection and never opens another, because that would be another session.
    let isSession: Bool
    /// The memory that results take because of `makeRoom`.
    let buffer = CHBufferedBytes()
    private let config: CHConfig
    private let limit: Int
    private let state: Mutex<State>

    init(_ config: CHConfig, isSession: Bool) throws {
        guard !config.hosts.isEmpty else { throw CHError.invalidConfiguration("No hosts to connect to") }
        guard config.pool.maxConnections > 0 else { throw CHError.invalidConfiguration("maxConnections must be at least 1") }
        self.config = config
        self.isSession = isSession
        limit = isSession ? 1 : config.pool.maxConnections
        // Every session has a pool of its own. If all started with the first host, it would get all of them.
        state = Mutex(State(nextHost: .random(in: config.hosts.indices)))
    }

    deinit {
        // Whoever uses a connection keeps the pool alive, so only idle ones are left.
        for idle in state.withLock({ $0.idle }) { idle.connection.abandon() }
    }

    /// The server of the latest connection, nil before the first one.
    var server: CHServerInfo? { state.withLock { $0.server } }
    var isClosed: Bool { state.withLock { $0.isClosed } }

    // MARK: Borrowing

    /// Every successful call must be followed by `release`.
    func lease() async throws -> CHConnection {
        try Task.checkCancellation()
        var idle = try await takePlace()
        do {
            while let candidate = idle {
                if candidate.connection.isIdle {
                    if await isAlive(candidate) { return candidate.connection }
                    await candidate.connection.close()
                    try Task.checkCancellation()
                    // The others are probably dead too, and finding out takes time.
                    break
                }
                await candidate.connection.close()
                idle = state.withLock { $0.idle.popLast() }
            }
            if isSession, server != nil {
                throw CHError.connection("The session was lost with its connection; start a new one with withSession")
            }
            return try await connect()
        } catch {
            _ = pass(on: nil)
            throw error
        }
    }

    /// - Parameter error: Why the query failed, if it did.
    /// - Returns: False if the connection was shut down by `close` in the meantime.
    @discardableResult
    func release(_ connection: CHConnection, after error: (any Error)?) async -> Bool {
        if let error { connection.logFailure(error) }
        let isAbandoned = state.withLock { state in
            let id = ObjectIdentifier(connection)
            state.results[id] = nil
            state.streams[id] = nil
            return state.abandoned.remove(id) != nil
        }
        guard !isAbandoned else {
            await connection.close()
            return false
        }
        if connection.isIdle, pass(on: Idle(connection: connection, since: .now, needsCheck: error != nil)) { return true }
        // If the response was not read to its end, the server may still be sending it.
        await connection.close()
        _ = pass(on: nil)
        return true
    }

    /// Waits for the right to use an idle connection or, if the result is nil, to open one.
    private func takePlace() async throws -> Idle? {
        enum Outcome { case ready(Idle?), waiting(CHPromise<Idle?>) }
        let outcome = try state.withLock { state -> Outcome in
            guard !state.isClosed else { throw CHError.clientClosed }
            if let idle = state.idle.popLast() {
                state.active += 1
                return .ready(idle)
            }
            if state.active < limit {
                state.active += 1
                return .ready(nil)
            }
            let turn = CHPromise<Idle?>()
            state.waiters.append(turn)
            return .waiting(turn)
        }
        switch outcome {
        case .ready(let idle): return idle
        case .waiting(let turn):
            config.logger?.debug("Waiting for a free connection", metadata: ["max_connections": "\(limit)"])
            makeRoom()
            if let timeout = config.pool.waitTimeout {
                turn.expire(after: timeout, on: config.eventLoops.next(), .unavailable(
                    "No connection became free in \(timeout), all \(limit) are in use. Results that are still being read count too"
                ))
            }
            do {
                return try await turn.value()
            } catch {
                state.withLock { $0.waiters.removeAll { $0 === turn } }
                throw error
            }
        }
    }

    /// Hands a connection, or the right to open one, to the query that waits longest, or keeps it for later.
    /// Returns false if the pool is closed and does not want the connection.
    private func pass(on idle: Idle?) -> Bool {
        let (isTaken, mustStartTimer) = state.withLock { state -> (Bool, Bool) in
            if state.isClosed, idle != nil { return (false, false) }
            while let waiter = state.waiters.popFirst() {
                // Those who were cancelled or timed out do not take their turn.
                if waiter.settle(.success(idle)) { return (true, false) }
            }
            state.active -= 1
            state.settleClosers()
            guard let idle else { return (true, false) }
            state.idle.append(idle)
            // A session would lose its temporary tables.
            guard !isSession, !state.hasTimer else { return (true, false) }
            state.hasTimer = true
            return (true, true)
        }
        if mustStartTimer { closeUnused(in: config.pool.maxIdleTime) }
        return isTaken
    }

    private func isAlive(_ idle: Idle) async -> Bool {
        guard idle.needsCheck || .now - idle.since > Self.trustedIdleTime else { return true }
        return (try? await idle.connection.ping(timeout: min(config.connectTimeout, .seconds(5)))) == true
    }

    // MARK: Results and streams

    /// Registers a result that is being read, so that it can be stopped when the client is closed.
    func add(_ result: any CHOpenResult, on connection: CHConnection) {
        let isClosed = state.withLock { state in
            state.results[ObjectIdentifier(connection)] = result
            return state.isClosed
        }
        // `close` may have come between `lease` and here and found no result to stop.
        if isClosed { result.stop(CHError.clientClosed) }
        makeRoom()
    }

    /// Registers an insert that waits for data from the application.
    func addStream(on connection: CHConnection) throws {
        try state.withLock { state in
            guard !state.isClosed else { throw CHError.clientClosed }
            state.streams[ObjectIdentifier(connection)] = connection
        }
    }

    /// If results and streams have taken all connections, the loops over them may be waiting for one another: each has
    /// started a query that needs one more. Moving the results to memory frees their connections.
    private func makeRoom() {
        let results = state.withLock { state in
            let isStuck = !state.waiters.isEmpty && state.results.count + state.streams.count >= limit
            return isStuck ? Array(state.results.values) : []
        }
        for result in results {
            result.bufferRest { [self] in buffer.count < config.pool.maxBufferedBytes && state.withLock { !$0.waiters.isEmpty } }
        }
    }

    // MARK: Closing

    /// Waits for statements and inserts and stops results and streams.
    func close() async {
        let done = CHPromise<Void>()
        let (connections, waiters, results, connecting) = state.withLock { state in
            state.isClosed = true
            state.active -= state.streams.count
            state.abandoned.formUnion(state.streams.keys)
            defer {
                state.idle = []
                state.waiters = []
                state.streams = [:]
            }
            state.closers.append(done)
            state.settleClosers()
            return (
                state.idle.map(\.connection) + state.streams.values, state.waiters, Array(state.results.values), state.connecting.values
            )
        }
        for waiter in waiters { waiter.settle(.failure(CHError.clientClosed)) }
        for result in results { result.stop(CHError.clientClosed) }
        for task in connecting { task.cancel() }
        for connection in connections { connection.abandon() }
        for connection in connections { await connection.close() }
        try? await done.valueIgnoringCancellation()
    }

    /// One timer serves all connections. It runs only while there are idle ones.
    private func closeUnused(in delay: Duration) {
        config.eventLoops.next().scheduleTask(in: TimeAmount(delay)) { [weak self, maxIdleTime = config.pool.maxIdleTime] in
            guard let self else { return }
            let (expired, next) = self.state.withLock { state in
                let now = ContinuousClock.now
                let expired = state.idle.prefix { now - $0.since >= maxIdleTime }
                state.idle.removeFirst(expired.count)
                state.hasTimer = !state.idle.isEmpty
                return (expired, state.idle.first.map { maxIdleTime - (now - $0.since) })
            }
            for idle in expired { idle.connection.abandon() }
            if let next { self.closeUnused(in: next) }
        }
    }

    // MARK: Connecting

    /// Opens a connection in a task of its own, which `close` can cancel.
    private func connect() async throws -> CHConnection {
        let (id, task) = try state.withLock { state in
            guard !state.isClosed else { throw CHError.clientClosed }
            state.nextID += 1
            let task = Task { try await tryHosts() }
            state.connecting[state.nextID] = task
            return (state.nextID, task)
        }
        defer { state.withLock { $0.connecting[id] = nil } }
        do {
            return try await withTaskCancellationHandler { try await task.value } onCancel: { task.cancel() }
        } catch {
            try Task.checkCancellation()
            throw isClosed ? CHError.clientClosed : error
        }
    }

    /// Tries the hosts in turn until one accepts the client or the time is up.
    private func tryHosts() async throws -> CHConnection {
        let deadline = ContinuousClock.now + config.connectTimeout
        // A query that was cut short in a session is worth waiting for. Elsewhere a new connection is faster.
        let patience = isSession ? config.queryTimeout ?? .seconds(60) : .seconds(1)
        var lastError: any Error = CHError.unavailable("Timed out connecting to ClickHouse")
        var hosts = nextHosts()
        while true {
            for (index, host) in hosts.enumerated().reversed() {
                // Split the remaining time evenly across untried hosts.
                let left = deadline - .now
                guard left > .zero else { throw lastError }
                do {
                    let connection = try await CHConnection.connect(
                        to: host, config, deadline: .now + left / (index + 1), patience: patience
                    )
                    let isClosed = state.withLock { state in
                        state.server = connection.server
                        return state.isClosed
                    }
                    guard !isClosed else {
                        await connection.close()
                        throw CHError.clientClosed
                    }
                    return connection
                } catch {
                    // Without this check a cancelled task would reconnect in a tight loop until the deadline.
                    try Task.checkCancellation()
                    lastError = error
                    switch error as? CHError {
                    case .invalidConfiguration, .clientClosed: throw error
                    // A wrong password or certificate does not get better with time, but another host may be fine.
                    case .server, .unsupported, .tls: hosts.remove(at: index)
                    // Tells apart that the query was not even sent.
                    case .timeout(let text), .connection(let text): lastError = CHError.unavailable(text)
                    default: break
                    }
                    config.logger?.warning("Cannot connect to ClickHouse", metadata: ["host": "\(host.name)", "error": "\(error)"])
                }
            }
            guard !hosts.isEmpty, deadline - .now > .milliseconds(200) else { throw lastError }
            try await Task.sleep(for: .milliseconds(200))
        }
    }

    /// The hosts to try, the first one last.
    private func nextHosts() -> [CHHost] {
        switch config.hostSelection {
        case .random: return config.hosts.shuffled()
        case .roundRobin:
            let start = state.withLock { state in
                defer { state.nextHost = (state.nextHost + 1) % config.hosts.count }
                return state.nextHost
            }
            return (config.hosts[start...] + config.hosts[..<start]).reversed()
        }
    }
}

/// Counts the bytes of all results that a client has moved to memory.
final class CHBufferedBytes: Sendable {
    private let total = Atomic(0)

    var count: Int { total.load(ordering: .relaxed) }

    func add(_ bytes: Int) {
        total.add(bytes, ordering: .relaxed)
    }
}

/// A result that is still being read and holds a connection.
protocol CHOpenResult: Sendable {
    /// - Parameter reason: What a loop that goes on reading gets.
    func stop(_ reason: any Error)
    /// Moves the rest to memory to free the connection, as long as that is needed.
    func bufferRest(while isNeeded: @escaping @Sendable () -> Bool)
}
