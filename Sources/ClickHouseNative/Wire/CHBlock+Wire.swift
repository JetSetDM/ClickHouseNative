import NIOCore

extension CHBlock {
    /// An empty block ends the data of an INSERT and the list of external tables of a query.
    static let empty = CHBlock(uncheckedColumns: [], rowCount: 0)

    func write(to writer: inout CHWireWriter, revision: Int) {
        // Block info: field 1 is is_overflows, field 2 is bucket_num. Both matter only between servers.
        writer.writeVarInt(0)
        writer.writeVarInt(UInt64(columns.count))
        writer.writeVarInt(UInt64(rowCount))
        for column in columns {
            writer.writeString(column.name)
            writer.writeString(column.type.description)
            // The usual layout, see CHLayout.
            if revision >= CHProtocol.layouts { writer.writeInteger(UInt8(0)) }
            // Empty blocks carry no column data and no state prefixes.
            guard rowCount > 0 else { continue }
            column.type.writeVersions(&writer)
            column.storage.write(to: &writer, type: column.type)
        }
    }
}

/// Incrementally parses a block across chunks, keeping finished columns so they aren't re-parsed.
struct CHBlockParser {
    private struct PendingColumn {
        let name: String
        let type: CHType
        let layout: CHLayout?
        var scanner: CHColumnScanner
    }

    let revision: Int
    private var size: (columns: Int, rows: Int)?
    private var columns: [CHColumn] = []
    private var pending: PendingColumn?

    init(revision: Int) {
        self.revision = revision
    }

    /// Consumes complete parts of the block from `buffer`, or returns nil if more bytes are needed.
    mutating func parse(_ buffer: inout ByteBuffer) throws -> CHBlock? {
        do {
            if size == nil {
                size = try buffer.consume { reader in
                    try Self.skipBlockInfo(&reader)
                    return (try reader.readCount(), try reader.readCount())
                }
            }
            guard let size else { return nil }
            guard size.columns > 0 || size.rows == 0 else {
                throw CHError.malformedData("A block has \(size.rows) rows but no columns")
            }
            while columns.count < size.columns {
                if pending == nil {
                    pending = try buffer.consume { reader in
                        let name = try reader.readString()
                        let type = try CHType(parsing: try reader.readString())
                        let hasLayout = revision >= CHProtocol.layouts ? try reader.readInteger(UInt8.self) != 0 : false
                        let layout = hasLayout ? try CHLayout(for: type, reading: &reader) : nil
                        return PendingColumn(
                            name: name, type: type, layout: layout, scanner: CHColumnScanner(type: type, rows: size.rows, layout: layout)
                        )
                    }
                }
                var storage = pending!.type.emptyStorage()
                // Empty blocks carry no column data and no state prefixes.
                if size.rows > 0 {
                    guard try buffer.withUnsafeReadableBytes({ try pending!.scanner.isComplete($0) }) else { return nil }
                    let type = pending!.type
                    storage = try buffer.consume(upTo: pending!.scanner.position) { reader in
                        try reader.skip(type.versioned.count * 8)
                        return try type.readValues(size.rows, &reader, pending!.layout)
                    }
                }
                columns.append(CHColumn(name: pending!.name, type: pending!.type, storage: storage))
                pending = nil
            }
            return CHBlock(uncheckedColumns: columns, rowCount: size.rows)
        } catch is CHIncompleteData {
            return nil
        }
    }

    private static func skipBlockInfo(_ reader: inout CHWireReader) throws {
        while true {
            switch try reader.readVarInt() {
            case 0: return
            case 1: try reader.skip(1)
            case 2: try reader.skip(4)
            case let field: throw CHError.unsupported("Unknown block info field: \(field)")
            }
        }
    }
}

extension ByteBuffer {
    /// Reads from the start of the buffer and moves past what was read, unless `body` throws.
    /// - Parameter limit: How many bytes `body` may see.
    mutating func consume<T>(upTo limit: Int = .max, _ body: (inout CHWireReader) throws -> T) throws -> T {
        var length = 0
        let result = try withUnsafeReadableBytes { bytes in
            var reader = CHWireReader(UnsafeRawBufferPointer(rebasing: bytes.prefix(limit)))
            let result = try body(&reader)
            length = reader.position
            return result
        }
        moveReaderIndex(forwardBy: length)
        return result
    }
}
