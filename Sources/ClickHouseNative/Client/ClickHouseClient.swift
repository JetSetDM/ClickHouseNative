import Synchronization

/// A ClickHouse client for any number of tasks.
///
/// It keeps a pool of connections, `CHConfig.pool` says how many. Every query uses one that is free, so queries run in
/// parallel, and one after another may use different connections. Things that belong to a session, such as temporary
/// tables, `SET` and `USE`, work only inside of `withSession`.
public final class ClickHouseClient: Sendable {
    let config: CHConfig
    let pool: CHPool
    /// The columns that the properties of models belong to, by table and properties.
    let knownColumns = Mutex<[[String]: [String]]>([:])

    /// Connects to the first host that answers.
    public convenience init(_ config: CHConfig) async throws {
        try await self.init(config, isSession: false)
    }

    private init(_ config: CHConfig, isSession: Bool) async throws {
        self.config = config
        pool = try CHPool(config, isSession: isSession)
        // The first connection shows right away whether the configuration works.
        await pool.release(try await pool.lease(), after: nil)
    }

    /// Connects, runs `body` and closes the client.
    public static func withClient<T: Sendable>(
        _ config: CHConfig,
        isolation: isolated (any Actor)? = #isolation,
        _ body: (ClickHouseClient) async throws -> T
    ) async throws -> T {
        try await ClickHouseClient(config).run(body)
    }

    /// Runs `body` with a client whose queries all share one session, so temporary tables and `SET` work reliably.
    ///
    ///     try await client.withSession { session in
    ///         try await session.execute("CREATE TEMPORARY TABLE ids (id UInt64)")
    ///         try await session.insert(into: "ids", columns: ["id": ids])
    ///         return try await session.query("SELECT * FROM users WHERE id IN ids", as: User.self)
    ///     }
    ///
    /// The session has a connection of its own, which does not count towards `maxConnections`. If it is lost, the
    /// remaining queries throw instead of continuing in a new session, where a temporary table could be mistaken for a
    /// permanent one with the same name.
    public func withSession<T: Sendable>(
        isolation: isolated (any Actor)? = #isolation,
        _ body: (ClickHouseClient) async throws -> T
    ) async throws -> T {
        guard !pool.isClosed else { throw CHError.clientClosed }
        return try await ClickHouseClient(config, isSession: true).run(body)
    }

    private func run<T: Sendable>(
        isolation: isolated (any Actor)? = #isolation,
        _ body: (ClickHouseClient) async throws -> T
    ) async throws -> T {
        do {
            let result = try await body(self)
            await close()
            return result
        } catch {
            await close()
            throw error
        }
    }

    // MARK: Queries

    /// Runs a query and returns its rows as they arrive.
    /// - Parameters:
    ///   - parameters: Values for placeholders like `{id:UInt64}`, see `CHParameters`.
    ///   - id: Shown in `system.query_log`; a random one by default.
    ///   - timeout: Replaces `CHConfig.queryTimeout` for this query. Statements like `OPTIMIZE` or `ALTER ... UPDATE` with
    ///     `mutations_sync` need more, because the server sends nothing while it runs them.
    public func query(
        _ sql: String, parameters: CHParameters = [:], settings: CHSettings = [:], id: String? = nil, timeout: Duration? = nil
    ) async throws -> CHResult {
        CHResult(try await start(CHStatement(sql: sql, parameters: parameters, settings: settings, id: id, timeout: timeout)) { response in
            // The last block has no columns and only marks the end of the data.
            if case .data(let block) = response, !block.columns.isEmpty { return block }
            return nil
        })
    }

    /// Runs a query and reads all rows as models. A scalar type reads the first column.
    public func query<T: Decodable>(
        _ sql: String, parameters: CHParameters = [:], settings: CHSettings = [:], id: String? = nil,
        timeout: Duration? = nil, as type: T.Type
    ) async throws -> [T] {
        try await query(sql, parameters: parameters, settings: settings, id: id, timeout: timeout).all(as: type)
    }

    /// Runs a query and decodes the first row, or returns nil if there is none.
    ///
    ///     let count = try await client.queryOne("SELECT count() FROM users", as: Int.self)
    ///
    /// The server is told to stop if it goes on after the first rows.
    public func queryOne<T: Decodable>(
        _ sql: String, parameters: CHParameters = [:], settings: CHSettings = [:], id: String? = nil,
        timeout: Duration? = nil, as type: T.Type
    ) async throws -> T? {
        try checkSession(sql)
        var first: Result<T, any Error>?
        try await withConnection { connection in
            try await connection.send(CHStatement(sql: sql, parameters: parameters, settings: settings, id: id, timeout: timeout))
            while let response = try await connection.receive() {
                switch response {
                case .data(let block) where block.rowCount > 0:
                    // A failure is kept until the end of the response, so that it does not cost the connection.
                    first = Result { try block.rows[0].decode(type) }
                    return try await connection.finish()
                case .exception(let error): throw CHError.server(error)
                case .endOfStream: return
                default: continue
                }
            }
            throw CHError.connection("The server closed the connection before the end of the result")
        }
        return try first?.get()
    }

    /// Runs a query together with progress, totals, extremes and statistics.
    public func events(
        _ sql: String, parameters: CHParameters = [:], settings: CHSettings = [:], id: String? = nil, timeout: Duration? = nil
    ) async throws -> CHEvents {
        CHEvents(try await start(CHStatement(sql: sql, parameters: parameters, settings: settings, id: id, timeout: timeout)) { response in
            switch response {
            // Blocks without rows only describe the columns or mark the end of the data.
            case .data(let block): return block.rowCount > 0 ? .data(block) : nil
            case .progress(let progress): return .progress(progress)
            case .totals(let block): return .totals(block)
            case .extremes(let block): return .extremes(block)
            case .profile(let profile): return .profile(profile)
            case .hello, .pong, .exception, .endOfStream: return nil
            }
        })
    }

    /// Runs a statement and ignores its result.
    public func execute(
        _ sql: String, parameters: CHParameters = [:], settings: CHSettings = [:], id: String? = nil, timeout: Duration? = nil
    ) async throws {
        try checkSession(sql)
        try await withConnection { connection in
            try await Self.read(connection, CHStatement(sql: sql, parameters: parameters, settings: settings, id: id, timeout: timeout)) { _ in }
        }
    }

    static func read(_ connection: CHConnection, _ statement: CHStatement, _ onBlock: (CHBlock) throws -> Void) async throws {
        try await connection.send(statement)
        while let response = try await connection.receive() {
            switch response {
            case .data(let block): if !block.columns.isEmpty { try onBlock(block) }
            case .exception(let error): throw CHError.server(error)
            case .endOfStream: return
            default: continue
            }
        }
        throw CHError.connection("The server closed the connection before the end of the result")
    }

    // MARK: Connections

    /// The server of the latest connection.
    public var server: CHServerInfo {
        // Set by the initializer, which does not return without a connection.
        pool.server!
    }

    /// Checks that the server answers.
    public func ping() async throws {
        try await withConnection { connection in
            guard try await connection.ping(timeout: config.queryTimeout ?? .seconds(60)) else {
                throw CHError.connection("The server did not answer a ping")
            }
        }
    }

    /// Closes all connections. Statements and inserts that are running finish first. Results that are still being read and
    /// inserts from an `AsyncSequence` are stopped, because they may have no end. Everything after that throws
    /// `CHError.clientClosed`. Sessions have to be closed by leaving `withSession`.
    public func close() async {
        await pool.close()
    }

    /// - Parameter isStream: True if `body` waits for data from the application.
    func withConnection<T>(isStream: Bool = false, _ body: (CHConnection) async throws -> T) async throws -> T {
        let connection = try await pool.lease()
        do {
            if isStream { try pool.addStream(on: connection) }
            let result = try await body(connection)
            await pool.release(connection, after: nil)
            return result
        } catch {
            let isOpen = await pool.release(connection, after: error)
            throw isOpen ? error : CHError.clientClosed
        }
    }

    /// Refuses statements that would change one connection of many and surprise whoever gets it next.
    private func checkSession(_ sql: String) throws {
        guard !pool.isSession, let statement = CHPlaceholderScanner.sessionStatement(in: sql) else { return }
        throw CHError.needsSession(
            "\(statement) affects only one of the connections of the client; run it and the queries that need it in withSession. "
                + "Settings and the database for all queries belong in CHConfig"
        )
    }

    /// Sends the query. The connection stays in use until the result has been read.
    private func start<Element: Sendable>(
        _ statement: CHStatement, _ transform: @escaping @Sendable (CHResponse) -> Element?
    ) async throws -> CHResponseReader<Element> {
        try checkSession(statement.sql)
        let connection = try await pool.lease()
        do {
            try await connection.send(statement)
        } catch {
            await pool.release(connection, after: error)
            throw error
        }
        let reader = CHResponseReader(
            connection: connection,
            bufferedBytes: pool.buffer,
            onFinish: { [pool] error in await pool.release(connection, after: error) },
            transform: transform
        )
        pool.add(reader, on: connection)
        return reader
    }
}

/// What the caller wants the server to run.
struct CHStatement: Sendable {
    var sql: String
    var parameters: CHParameters = [:]
    var settings: CHSettings = [:]
    var id: String?
    /// nil means `CHConfig.queryTimeout`.
    var timeout: Duration?
}
