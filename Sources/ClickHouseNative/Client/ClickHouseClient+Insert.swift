import Foundation

extension ClickHouseClient {
    // Everything is converted before the first byte is sent, so a value that does not fit stops the whole insert. Only
    // inserts from an AsyncSequence, further down, cannot do that.
    // Large inserts are sent in several blocks. If the connection breaks in between, the table may have some of them.

    /// Inserts models. Properties are matched to columns by name; columns without a property get their default.
    /// - Parameters:
    ///   - table: `users` or `database.users`. The names are quoted, so they may contain anything but the dot.
    ///   - database: If given, `table` is only the name of the table and may contain dots.
    public func insert<Rows: Sequence>(
        into table: String, database: String? = nil, _ rows: Rows,
        settings: CHSettings = [:], id: String? = nil, timeout: Duration? = nil
    ) async throws where Rows.Element: Encodable {
        let collector = CHRowCollector()
        for row in rows { try collector.append(row) }
        guard collector.count > 0 else { return }
        let options = CHStatement(sql: "", settings: settings, id: id, timeout: timeout)
        try await insert(into: Self.quoteTable(table, database), collector.names, options) { index, type in
            try collector.column(at: index, type: type)
        }
    }

    /// Inserts columns: `["id": [1, 2], "name": ["Ann", "Bob"]]`. Columns not listed get their default.
    public func insert(
        into table: String, database: String? = nil, columns: KeyValuePairs<String, any CHColumnValues>,
        settings: CHSettings = [:], id: String? = nil, timeout: Duration? = nil
    ) async throws {
        try await insert(into: table, database: database, columns: columns.map { ($0.key, $0.value) }, settings: settings, id: id, timeout: timeout)
    }

    /// Inserts columns that are put together at run time.
    public func insert(
        into table: String, database: String? = nil, columns: [(name: String, values: any CHColumnValues)],
        settings: CHSettings = [:], id: String? = nil, timeout: Duration? = nil
    ) async throws {
        let count = columns.first?.values.count ?? 0
        for (name, values) in columns where values.count != count {
            throw CHError.invalidValue("Column \(name) has \(values.count) values, expected \(count)")
        }
        guard count > 0 else { return }
        let options = CHStatement(sql: "", settings: settings, id: id, timeout: timeout)
        try await insert(into: Self.quoteTable(table, database), columns.map(\.name), options) { index, type in
            try columns[index].values.makeColumn(columns[index].name, type)
        }
    }

    /// Inserts a block, for example one read from another table. Values are converted if the column types differ,
    /// as long as nothing is lost.
    public func insert(
        into table: String, database: String? = nil, _ block: CHBlock,
        settings: CHSettings = [:], id: String? = nil, timeout: Duration? = nil
    ) async throws {
        guard block.rowCount > 0 else { return }
        let options = CHStatement(sql: "", settings: settings, id: id, timeout: timeout)
        try await insert(into: Self.quoteTable(table, database), block.columns.map(\.name), options) { index, type in
            try block.columns[index].converted(to: type)
        }
    }

    // MARK: Streaming

    /// Inserts models as they come, for data that does not fit in memory or is not complete yet. The sequence can also be
    /// a result: `client.insert(into: "archive", client.query("SELECT * FROM users").decode(User.self))`.
    ///
    /// The rows are sent in batches, at least once a second while rows come. ClickHouse stores them in portions of about a
    /// million, so they do not show up immediately. The insert takes one connection until the sequence ends. If the
    /// sequence has no end, finish an insert from time to time and start a new one. If no row comes for the
    /// `receive_timeout` of the server, 300 seconds by default, the server gives up, and the next row fails.
    ///
    /// The first batch is sent before the last rows are known, so a value that does not fit can leave a part of the rows
    /// in the table.
    ///
    /// If the sequence throws or the task is cancelled, the server drops what it has not stored yet. ClickHouse 22 stores
    /// everything that has arrived.
    public func insert<Rows: AsyncSequence>(
        into table: String, database: String? = nil, _ rows: Rows,
        settings: CHSettings = [:], id: String? = nil, timeout: Duration? = nil
    ) async throws where Rows.Element: Encodable {
        var batches = CHRowBatches(rows)
        guard try await batches.collect() else { return try Task.checkCancellation() }
        let options = CHStatement(sql: "", settings: settings, id: id, timeout: timeout)
        try await insert(into: Self.quoteTable(table, database), batches.names, options, isStream: true) { try await batches.next($0) }
    }

    /// Inserts blocks as they come, the fastest way to copy a result:
    /// `client.insert(into: "archive", client.query("SELECT * FROM users").blocks)`.
    ///
    /// All blocks need the same column names. Everything else is like with models.
    public func insert<Blocks: AsyncSequence>(
        into table: String, database: String? = nil, _ blocks: Blocks,
        settings: CHSettings = [:], id: String? = nil, timeout: Duration? = nil
    ) async throws where Blocks.Element == CHBlock {
        var iterator = blocks.makeAsyncIterator()
        func next() async throws -> CHBlock? {
            while let block = try await iterator.next() {
                if block.rowCount > 0 { return block }
            }
            return nil
        }
        guard var block = try await next() else { return try Task.checkCancellation() }
        let names = block.columns.map(\.name)
        var isFirst = true
        let options = CHStatement(sql: "", settings: settings, id: id, timeout: timeout)
        try await insert(into: Self.quoteTable(table, database), names, options, isStream: true) { types in
            if isFirst {
                isFirst = false
            } else {
                guard let new = try await next() else { return nil }
                guard new.columns.count == names.count, zip(new.columns, names).allSatisfy({ isSameName($0.name, $1) }) else {
                    throw CHError.invalidValue("A block has the columns \(new.names.list), the first one had \(block.names.list)")
                }
                block = new
            }
            return try zip(block.columns, types).map { try $0.converted(to: $1) }
        }
    }

    // MARK: Sending

    /// Inserts columns that are all there.
    private func insert(
        into table: String,
        _ names: [String],
        _ options: CHStatement,
        columnAt makeColumn: (_ index: Int, _ type: CHType) throws -> CHColumn
    ) async throws {
        var isDone = false
        try await insert(into: table, names, options, isStream: false) { types in
            defer { isDone = true }
            return isDone ? nil : try types.enumerated().map { try makeColumn($0, $1) }
        }
    }

    /// - Parameters:
    ///   - options: Everything about the statement but its SQL.
    ///   - next: Gets the types of the columns in the order of `names`. Returns the next rows or nil at the end.
    private func insert(
        into table: String,
        _ names: [String],
        _ options: CHStatement,
        isStream: Bool,
        _ next: (_ types: [CHType]) async throws -> [CHColumn]?
    ) async throws {
        guard !names.isEmpty else { throw CHError.invalidValue("There are no columns to insert") }
        var hasStarted = false
        func send(_ columnNames: [String], _ connection: CHConnection) async throws {
            var statement = options
            let list = columnNames.map { quote($0, with: "`") }.joined(separator: ", ")
            statement.sql = "INSERT INTO \(table) (\(list)) VALUES"
            try await connection.insert(statement) { sample in
                guard sample.columns.count == names.count else {
                    throw CHError.malformedData("The server expects \(sample.columns.count) columns, sent \(names.count)")
                }
                hasStarted = true
                guard var columns = try await next(sample.columns.map(\.type)) else { return nil }
                for index in columns.indices { columns[index].name = sample.columns[index].name }
                return try CHBlock(columns)
            }
        }
        try await withConnection(isStream: isStream) { connection in
            let key = [table] + names
            var columns = knownColumns.withLock { $0[key] }
            // Columns rarely have capital letters, so names like `userName` are looked up first. Others are tried as
            // they are, which saves a round trip.
            if columns == nil, names.contains(where: { $0.contains(where: \.isUppercase) }) {
                columns = try await resolve(names, table, options.settings, connection)
            }
            if columns == nil { try Self.checkDistinct(names, for: names) }
            do {
                try await send(columns ?? names, connection)
            } catch CHError.server(let error) where error.code == 16 && !hasStarted { // NO_SUCH_COLUMN_IN_TABLE
                // The names mean other columns, or the table has changed.
                let resolved = try await resolve(names, table, options.settings, connection)
                guard resolved != columns ?? names else { throw CHError.server(error) }
                try await send(resolved, connection)
            }
        }
    }

    /// Finds the columns that the names stand for. Names without one are left for the server to complain about.
    private func resolve(
        _ names: [String], _ table: String, _ settings: CHSettings, _ connection: CHConnection
    ) async throws -> [String] {
        var known: [String] = []
        try await Self.read(connection, CHStatement(sql: "DESCRIBE TABLE \(table)", settings: settings)) { block in
            known += try block.column("name", as: String.self)
        }
        let columns = CHNames(known)
        let resolved = names.map { name in columns.index(of: name).map { known[$0] } ?? name }
        try Self.checkDistinct(resolved, for: names)
        knownColumns.withLock { cache in
            // Only an endless number of different tables gets that far.
            if cache.count >= 1_000 { cache = [:] }
            cache[[table] + names] = resolved
        }
        return resolved
    }

    private static func checkDistinct(_ columns: [String], for names: [String]) throws {
        var seen: [[UInt8]: String] = [:]
        for (column, name) in zip(columns, names) {
            if let other = seen.updateValue(name, forKey: Array(column.utf8)) {
                throw CHError.invalidValue("Both \(other) and \(name) belong to the column \(column)")
            }
        }
    }

    static func quoteTable(_ table: String, _ database: String?) -> String {
        if let database { return quote(database, with: "`") + "." + quote(table, with: "`") }
        guard let dot = table.utf8.firstIndex(of: UInt8(ascii: ".")) else { return quote(table, with: "`") }
        return quote(String(table[..<dot]), with: "`") + "." + quote(String(table[table.utf8.index(after: dot)...]), with: "`")
    }
}

/// Turns a sequence of models into batches of columns.
private struct CHRowBatches<Rows: AsyncSequence> where Rows.Element: Encodable {
    private static var batchBytes: Int { 16 << 20 }
    private static var maxRows: Int { 1 << 16 }
    private static var maxAge: Duration { .seconds(1) }

    private var iterator: Rows.AsyncIterator
    private let collector = CHRowCollector()
    /// Properties of the first batch. The INSERT names these columns, so there cannot be more later.
    private(set) var names: [String] = []
    /// Adapts to the size of the rows.
    private var rowsPerBatch = 1_000
    private var lastBatch = ContinuousClock.now
    private var isAtEnd = false

    init(_ rows: Rows) {
        iterator = rows.makeAsyncIterator()
    }

    /// Returns false if there are no more rows.
    mutating func collect() async throws -> Bool {
        while !isAtEnd, collector.count < rowsPerBatch, collector.byteCount < Self.batchBytes {
            if let row = try await iterator.next() { try collector.append(row) } else { isAtEnd = true }
            // With a slow sequence a full batch would take so long that the server gives up.
            if collector.count > 0, .now - lastBatch > Self.maxAge { break }
        }
        if names.isEmpty { names = collector.names }
        return collector.count > 0
    }

    mutating func next(_ types: [CHType]) async throws -> [CHColumn]? {
        // The first batch is there already, because the names were needed.
        if collector.count == 0 { guard try await collect() else { return nil } }
        guard collector.names.count == names.count else {
            throw CHError.invalidValue("The property \(collector.names[names.count]) is missing in the first rows; encode nil there")
        }
        let columns = try types.enumerated().map { try collector.column(at: $0, type: $1) }
        let rowSize = max(1, columns.reduce(0) { $0 + $1.storage.byteCount } / collector.count)
        rowsPerBatch = min(max(Self.batchBytes / rowSize, 1), Self.maxRows)
        collector.removeRows()
        lastBatch = .now
        return columns
    }
}

/// Values for a column of `insert(into:columns:)`: an array of any type that ClickHouse can store.
public protocol CHColumnValues: Sendable {
    var count: Int { get }
    func makeColumn(_ name: String, _ type: CHType) throws -> CHColumn
}

extension Array: CHColumnValues where Element: CHValue {
    public func makeColumn(_ name: String, _ type: CHType) throws -> CHColumn {
        do {
            return try CHColumn(name, type, self)
        } catch CHError.invalidValue(let reason) {
            throw CHError.invalidValue("Column \(name): \(reason)")
        }
    }
}
