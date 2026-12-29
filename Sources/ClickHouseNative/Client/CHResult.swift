/// The result of a query, a sequence of rows.
///
///     for try await row in try await client.query("SELECT id, name FROM users") {
///         print(try row.value("id", as: UInt64.self))
///     }
///
/// Rows are read from the server as you use them, so a result can be larger than memory. It can be read only once: as
/// rows, `blocks`, a column or models. Leaving the loop early stops the query. A loop that is cut short in any other way,
/// by `cancel()`, by cancelling the task or by closing the client, throws, so a part of a result never looks complete.
public struct CHResult: AsyncSequence, Sendable {
    public typealias Element = CHRow
    public typealias Failure = any Error

    /// The same result block by block. The fastest way to read many values: `try block.column("id", as: UInt64.self)`.
    public let blocks: Blocks

    init(_ reader: CHResponseReader<CHBlock>) {
        blocks = Blocks(owner: CHResultOwner(reader))
    }

    public func makeAsyncIterator() -> Iterator {
        Iterator(blocks: blocks.makeAsyncIterator())
    }

    /// Decodes every row: `client.query(sql).decode(User.self)`.
    public func decode<T: Decodable>(_ type: T.Type) -> Models<T> {
        Models(result: self)
    }

    /// Reads all rows into an array of models.
    public func all<T: Decodable>(as type: T.Type = T.self) async throws -> [T] {
        var result: [T] = []
        let isScalar = isRead(fromOneColumn: T.self)
        for try await block in blocks {
            for row in block.rows { result.append(try row.decode(type, isScalar: isScalar)) }
        }
        return result
    }

    /// Reads one column of the whole result: `client.query("SELECT id FROM users").column("id", as: UInt64.self)`.
    public func column<T: CHValue>(_ name: String, as type: T.Type = T.self) async throws -> [T] {
        var result: [T] = []
        // Includes the empty block that describes the columns, so a wrong name is noticed even if there are no rows.
        let source = CHIterationOwner(blocks.owner)
        while let block = try await source.next() { result += try block.column(name, as: type) }
        return result
    }

    /// Stops the query if the rest of the result is not needed.
    public func cancel() {
        blocks.owner.reader.stop()
    }

    public struct Iterator: AsyncIteratorProtocol {
        private var blocks: Blocks.Iterator
        private var block: CHBlock?
        private var next = 0

        fileprivate init(blocks: Blocks.Iterator) {
            self.blocks = blocks
        }

        public mutating func next() async throws -> CHRow? {
            try await next(isolation: nil)
        }

        // Runs on the caller's actor, so taking the next row of a block costs no thread switch.
        public mutating func next(isolation actor: isolated (any Actor)?) async throws -> CHRow? {
            while true {
                if let block, next < block.rowCount {
                    try blocks.source.checkStopped()
                    defer { next += 1 }
                    return CHRow(block: block, index: next)
                }
                guard let new = try await blocks.next(isolation: actor) else { return nil }
                block = new
                next = 0
            }
        }
    }

    public struct Blocks: AsyncSequence, Sendable {
        public typealias Element = CHBlock
        public typealias Failure = any Error

        fileprivate let owner: CHResultOwner<CHBlock>

        public func makeAsyncIterator() -> Iterator {
            Iterator(source: CHIterationOwner(owner))
        }

        public struct Iterator: AsyncIteratorProtocol {
            fileprivate let source: CHIterationOwner<CHBlock>

            public mutating func next() async throws -> CHBlock? {
                try await next(isolation: nil)
            }

            public mutating func next(isolation actor: isolated (any Actor)?) async throws -> CHBlock? {
                while let block = try await source.next() {
                    // The server starts with an empty block that only describes the columns.
                    if block.rowCount > 0 { return block }
                }
                return nil
            }
        }
    }

    public struct Models<T: Decodable>: AsyncSequence, Sendable {
        public typealias Element = T
        public typealias Failure = any Error

        fileprivate let result: CHResult

        public func makeAsyncIterator() -> Iterator {
            Iterator(rows: result.makeAsyncIterator())
        }

        /// Reads the rest of the result into an array.
        public func all() async throws -> [T] {
            try await result.all(as: T.self)
        }

        public struct Iterator: AsyncIteratorProtocol {
            fileprivate var rows: CHResult.Iterator
            private let isScalar = isRead(fromOneColumn: T.self)

            fileprivate init(rows: CHResult.Iterator) {
                self.rows = rows
            }

            public mutating func next() async throws -> T? {
                try await next(isolation: nil)
            }

            public mutating func next(isolation actor: isolated (any Actor)?) async throws -> T? {
                try await rows.next(isolation: actor)?.decode(T.self, isScalar: isScalar)
            }
        }
    }
}

/// Everything the server reports while it runs a query.
public enum CHEvent: Sendable {
    case data(CHBlock)
    case progress(CHProgress)
    /// The extra row of `WITH TOTALS`.
    case totals(CHBlock)
    /// Minimums and maximums, if the `extremes` setting is on.
    case extremes(CHBlock)
    case profile(CHProfile)
}

/// The events of a query in the order the server sends them.
public struct CHEvents: AsyncSequence, Sendable {
    public typealias Element = CHEvent
    public typealias Failure = any Error

    private let owner: CHResultOwner<CHEvent>

    init(_ reader: CHResponseReader<CHEvent>) {
        owner = CHResultOwner(reader)
    }

    public func makeAsyncIterator() -> Iterator {
        Iterator(source: CHIterationOwner(owner))
    }

    public func cancel() {
        owner.reader.stop()
    }

    public struct Iterator: AsyncIteratorProtocol {
        fileprivate let source: CHIterationOwner<CHEvent>

        public mutating func next() async throws -> CHEvent? {
            try await source.next()
        }

        public mutating func next(isolation actor: isolated (any Actor)?) async throws -> CHEvent? {
            try await source.next()
        }
    }
}
