/// A part of a result or of an insert: columns with the same number of rows.
public struct CHBlock: Sendable {
    /// Every row refers to its block, so a block is a single reference and cheap to copy.
    private final class Contents: Sendable {
        let columns: [CHColumn]
        let rowCount: Int
        let names: CHNames

        init(_ columns: [CHColumn], _ rowCount: Int) {
            self.columns = columns
            self.rowCount = rowCount
            names = CHNames(columns.map(\.name))
        }
    }

    private let contents: Contents

    public var columns: [CHColumn] { contents.columns }
    public var rowCount: Int { contents.rowCount }
    var names: CHNames { contents.names }

    init(uncheckedColumns columns: [CHColumn], rowCount: Int) {
        contents = Contents(columns, rowCount)
    }

    public init(_ columns: [CHColumn]) throws {
        let rowCount = columns.first?.count ?? 0
        for column in columns where column.count != rowCount {
            throw CHError.invalidValue("Column \(column.name) has \(column.count) rows, expected \(rowCount)")
        }
        self.init(uncheckedColumns: columns, rowCount: rowCount)
    }

    /// Finds a column by name; `userName` also finds `user_name`.
    public subscript(name: String) -> CHColumn? {
        names.index(of: name).map { columns[$0] }
    }

    /// The values of a column: `try block.column("id", as: UInt64.self)`.
    public func column<T: CHValue>(_ name: String, as _: T.Type = T.self) throws -> [T] {
        guard let column = self[name] else {
            throw CHError.invalidValue("No column named \(name); there are \(names.list)")
        }
        return try column.values()
    }

    public var rows: Rows { Rows(block: self) }

    /// Size of the values in memory, roughly.
    var byteCount: Int { columns.reduce(0) { $0 + $1.storage.byteCount } }

    /// The block in pieces of about 16 MiB for sending. ClickHouse puts small pieces together again before writing.
    func parts() -> some Sequence<CHBlock> {
        let rows = max(1, min(1 << 20, Int(Double(rowCount) * Double(16 << 20) / Double(max(byteCount, 1)))))
        return stride(from: 0, to: rowCount, by: rows).lazy.map { start in
            let range = start..<Swift.min(start + rows, rowCount)
            return CHBlock(uncheckedColumns: columns.map { $0.slice(range) }, rowCount: range.count)
        }
    }

    public struct Rows: RandomAccessCollection, Sendable {
        let block: CHBlock

        public var startIndex: Int { 0 }
        public var endIndex: Int { block.rowCount }
        public subscript(index: Int) -> CHRow { CHRow(block: block, index: index) }
    }
}
