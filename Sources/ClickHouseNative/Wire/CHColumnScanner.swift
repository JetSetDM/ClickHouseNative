/// Checks whether a full column has arrived without decoding it.
/// Tracks scan progress across chunks so each byte is visited once.
struct CHColumnScanner {
    private enum Step {
        case version(of: CHType)
        case skip(Int)
        case strings(Int)
        case column(CHType, rows: Int)
        /// The places of the values in a sparse column; `count` of them were found so far in all rows but `left`.
        case places(CHType, count: Int, left: Int)
        /// Array or Map offsets; the last one is the number of nested rows.
        case ends(rows: Int, nested: [CHType])
        case dictionary(keyType: CHType, rows: Int)
        case indexes(size: Int, rows: Int)
    }

    // LIFO work stack; push steps in reverse order.
    private var steps: [Step]
    // Byte offset already scanned.
    private(set) var position = 0

    init(type: CHType, rows: Int, layout: CHLayout? = nil) {
        steps = Self.columns(type, rows: rows, layout) + type.versioned.reversed().map { .version(of: $0) }
    }

    private static func columns(_ type: CHType, rows: Int, _ layout: CHLayout?) -> [Step] {
        guard let layout, layout.hasSparse else { return [.column(type, rows: rows)] }
        if layout.isSparse { return [.places(type, count: 0, left: rows)] }
        guard case .tuple(let elements) = type else { return [.column(type, rows: rows)] }
        return zip(elements, layout.elements).reversed().flatMap { columns($0.type, rows: rows, $1) }
    }

    /// Expects `bytes` to start at the first byte of the column, including bytes already scanned.
    mutating func isComplete(_ bytes: UnsafeRawBufferPointer) throws -> Bool {
        while let step = steps.popLast() {
            let available = bytes.count - position
            switch step {
            case .version(let type):
                // Checked here and not when decoding: with an unknown layout the scanner would wait for data forever.
                guard 8 <= available else { return wait(for: step) }
                try type.check(version: bytes.loadUnaligned(fromByteOffset: position, as: UInt64.self).littleEndian)
                position += 8
            case .skip(let count):
                guard count <= available else { return wait(for: step) }
                position += count
            case .strings(let count):
                let left = try skipStrings(count, in: bytes)
                guard left == 0 else { return wait(for: .strings(left)) }
            case .column(let type, let rows):
                try push(type, rows: rows)
            case .places(let type, var count, var left):
                while true {
                    guard let (group, next) = try CHWireReader.varInt(in: bytes, at: position) else {
                        return wait(for: .places(type, count: count, left: left))
                    }
                    position = next
                    guard group & CHLayout.lastGroupFlag == 0 else { break }
                    guard group < UInt64(left) else { throw CHError.malformedData("A sparse column has too many rows") }
                    left -= Int(group) + 1
                    count += 1
                }
                steps.append(.column(type, rows: count))
            case .ends(let rows, let nested):
                let length = try CHWireReader.multiply(rows, 8)
                guard length <= available else { return wait(for: step) }
                let last = rows == 0 ? 0 : try size(in: bytes, at: position + length - 8)
                position += length
                for type in nested.reversed() { steps.append(.column(type, rows: last)) }
            case .dictionary(let keyType, let rows):
                guard rows > 0 else { continue }
                guard 16 <= available else { return wait(for: step) }
                let header = bytes.loadUnaligned(fromByteOffset: position, as: UInt64.self).littleEndian
                let layout = try CHDictionaryLayout(header: header)
                position += 8
                steps.append(.indexes(size: layout.indexSize, rows: rows))
                if layout.hasKeys {
                    let keys = try size(in: bytes, at: position)
                    position += 8
                    steps.append(.column(keyType, rows: keys))
                }
            case .indexes(let size, let rows):
                // The number of rows is repeated before the indexes.
                steps.append(.skip(try CHWireReader.multiply(rows, size)))
                steps.append(.skip(8))
            }
        }
        return true
    }

    private mutating func wait(for step: Step) -> Bool {
        steps.append(step)
        return false
    }

    private mutating func push(_ type: CHType, rows: Int) throws {
        switch type {
        case .bool, .int8, .uint8, .enum8, .nothing:
            steps.append(.skip(rows))
        case .int16, .uint16, .enum16, .date:
            steps.append(.skip(try CHWireReader.multiply(rows, 2)))
        case .int32, .uint32, .float32, .date32, .dateTime, .ipv4:
            steps.append(.skip(try CHWireReader.multiply(rows, 4)))
        case .int64, .uint64, .float64, .dateTime64:
            steps.append(.skip(try CHWireReader.multiply(rows, 8)))
        case .int128, .uint128, .uuid, .ipv6:
            steps.append(.skip(try CHWireReader.multiply(rows, 16)))
        case .int256, .uint256:
            steps.append(.skip(try CHWireReader.multiply(rows, 32)))
        case .decimal(let precision, _):
            let size = precision <= 9 ? 4 : (precision <= 18 ? 8 : (precision <= 38 ? 16 : 32))
            steps.append(.skip(try CHWireReader.multiply(rows, size)))
        case .fixedString(let length):
            steps.append(.skip(try CHWireReader.multiply(rows, length)))
        case .string, .json:
            steps.append(.strings(rows))
        case .nullable(let nested):
            steps.append(.column(nested, rows: rows))
            steps.append(.skip(rows))
        case .tuple(let elements) where elements.isEmpty:
            steps.append(.skip(rows))
        case .tuple(let elements):
            for element in elements.reversed() { steps.append(.column(element.type, rows: rows)) }
        case .array(let nested):
            steps.append(.ends(rows: rows, nested: [nested]))
        case .map(let key, let value):
            steps.append(.ends(rows: rows, nested: [key, value]))
        case .lowCardinality(let nested):
            steps.append(.dictionary(keyType: nested.unwrapped, rows: rows))
        }
    }

    // Returns how many strings still need more bytes.
    private mutating func skipStrings(_ count: Int, in bytes: UnsafeRawBufferPointer) throws -> Int {
        var left = count
        while left > 0 {
            guard let (length, start) = try CHWireReader.varInt(in: bytes, at: position) else { return left }
            guard try CHWireReader.size(length) <= bytes.count - start else { return left }
            position = start + Int(length)
            left -= 1
        }
        return 0
    }

    private func size(in bytes: UnsafeRawBufferPointer, at offset: Int) throws -> Int {
        try CHWireReader.size(bytes.loadUnaligned(fromByteOffset: offset, as: UInt64.self).littleEndian)
    }
}
