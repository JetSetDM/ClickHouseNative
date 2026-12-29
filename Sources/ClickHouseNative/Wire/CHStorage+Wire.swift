// How the storage of a column is laid out in the native protocol.

private let lowCardinalityVersion: UInt64 = 1
/// The version of the JSON layout that carries text.
private let jsonTextVersion: UInt64 = 1

extension CHType {
    /// JSON and LowCardinality are preceded by a version. It comes once per column, before the values of all types,
    /// also when these types are nested in others.
    var versioned: [CHType] {
        switch self {
        case .json, .lowCardinality: return [self]
        case .nullable(let type), .array(let type): return type.versioned
        case .map(let key, let value): return key.versioned + value.versioned
        case .tuple(let elements): return elements.flatMap(\.type.versioned)
        default: return []
        }
    }

    func check(version: UInt64) throws(CHError) {
        if case .json = self {
            guard version == jsonTextVersion else {
                throw .unsupported(
                    "The server sent a JSON column in binary form; set output_format_native_write_json_as_string=1 "
                        + "for the query (ClickHouse 24.10+) or select toString(column)"
                )
            }
        } else if version != lowCardinalityVersion {
            throw .unsupported("Unknown LowCardinality version: \(version)")
        }
    }

    func writeVersions(_ writer: inout CHWireWriter) {
        for type in versioned {
            if case .json = type { writer.writeInteger(jsonTextVersion) } else { writer.writeInteger(lowCardinalityVersion) }
        }
    }

    func readValues(_ rows: Int, _ reader: inout CHWireReader) throws -> CHStorage {
        switch self {
        case .bool, .uint8: return .uint8(try reader.readArray(rows))
        case .int8, .enum8: return .int8(try reader.readArray(rows))
        case .int16, .enum16: return .int16(try reader.readArray(rows))
        case .int32, .date32: return .int32(try reader.readArray(rows))
        case .int64, .dateTime64: return .int64(try reader.readArray(rows))
        case .int128: return .int128(try reader.readArray(rows))
        case .int256: return .int256(try reader.readArray(rows))
        case .uint16, .date: return .uint16(try reader.readArray(rows))
        case .uint32, .dateTime, .ipv4: return .uint32(try reader.readArray(rows))
        case .uint64: return .uint64(try reader.readArray(rows))
        case .uint128: return .uint128(try reader.readArray(rows))
        case .uint256: return .uint256(try reader.readArray(rows))
        case .float32: return .float32(try reader.readArray(rows))
        case .float64: return .float64(try reader.readArray(rows))
        case .decimal(let precision, _):
            switch precision {
            case ...9: return .int32(try reader.readArray(rows))
            case ...18: return .int64(try reader.readArray(rows))
            case ...38: return .int128(try reader.readArray(rows))
            default: return .int256(try reader.readArray(rows))
            }
        case .string, .json: return .strings(try readStrings(rows, &reader))
        case .fixedString(let length): return .fixed(try readFixed(rows, length: length, &reader))
        case .ipv6: return .fixed(try readFixed(rows, length: 16, &reader))
        case .uuid:
            // Two little-endian halves, the first one holds the leading bytes of the UUID.
            var values = try readFixed(rows, length: 16, &reader)
            values.reverseHalves()
            return .fixed(values)
        case .nothing:
            // There is nothing to store, but ClickHouse still sends one byte per row.
            try reader.skip(rows)
            return .nothing(rows)
        case .nullable(let type):
            return .nullable(nulls: try reader.readArray(rows), try type.readValues(rows, &reader))
        case .lowCardinality(let type):
            return try readDictionary(of: type, rows, &reader)
        case .array(let type):
            let ends = try readEnds(rows, &reader)
            return .array(ends: ends, try type.readValues(ends.last ?? 0, &reader))
        case .map(let key, let value):
            let ends = try readEnds(rows, &reader)
            let keys = try key.readValues(ends.last ?? 0, &reader)
            return .map(ends: ends, keys: keys, values: try value.readValues(ends.last ?? 0, &reader))
        case .tuple(let elements):
            // An empty Tuple takes one byte per row, like Nothing.
            if elements.isEmpty { try reader.skip(rows) }
            return .tuple(count: rows, try elements.map { try $0.type.readValues(rows, &reader) })
        }
    }

    func readValues(_ rows: Int, _ reader: inout CHWireReader, _ layout: CHLayout?) throws -> CHStorage {
        guard let layout, layout.hasSparse else { return try readValues(rows, &reader) }
        if layout.isSparse {
            let isDefault = try CHLayout.readPlaces(rows, &reader)
            let values = try readValues(isDefault.count { $0 == 0 }, &reader)
            // What is left out is zero, also for an Enum without such a value, so its type must not get in here.
            return values.spread(over: isDefault, type: .nothing)
        }
        guard case .tuple(let elements) = self else { return try readValues(rows, &reader) }
        return .tuple(count: rows, try zip(elements, layout.elements).map { try $0.type.readValues(rows, &reader, $1) })
    }

    private func readFixed(_ rows: Int, length: Int, _ reader: inout CHWireReader) throws -> CHFixedBytes {
        CHFixedBytes(bytes: try reader.readArray(try CHWireReader.multiply(rows, length)), length: length)
    }

    private func readStrings(_ rows: Int, _ reader: inout CHWireReader) throws -> CHStrings {
        // Every string takes at least one byte, so a corrupt row count cannot cause a huge allocation.
        guard rows <= reader.remaining else { throw CHIncompleteData() }
        // The first pass finds the lengths and the second one copies into memory of exactly the right size.
        var measuring = reader
        var total = 0
        for _ in 0..<rows {
            let length = try measuring.readCount()
            try measuring.skip(length)
            total += length
        }
        var result = CHStrings()
        result.ends.reserveCapacity(rows)
        result.bytes.reserveCapacity(total)
        for _ in 0..<rows {
            result.append(try reader.readBytes(try reader.readCount()))
        }
        return result
    }

    private func readEnds(_ rows: Int, _ reader: inout CHWireReader) throws -> [Int] {
        let ends: [Int] = try reader.readArray(rows)
        var last = 0
        for end in ends {
            guard end >= last else { throw CHError.malformedData("Array offsets must be non-negative and non-decreasing") }
            last = end
        }
        return ends
    }

    private func readDictionary(of type: CHType, _ rows: Int, _ reader: inout CHWireReader) throws -> CHStorage {
        var keyType = type
        if case .nullable(let inner) = type { keyType = inner }
        guard rows > 0 else { return CHType.lowCardinality(type).emptyStorage() }

        let layout = try CHDictionaryLayout(header: try reader.readInteger())
        guard layout.hasKeys else { throw CHError.malformedData("LowCardinality without keys") }
        let keyCount = try CHWireReader.size(try reader.readInteger())
        let keys = try keyType.readValues(keyCount, &reader)
        // One block holds one dictionary in the native protocol.
        guard try reader.readInteger(UInt64.self) == UInt64(rows) else {
            throw CHError.malformedData("Unexpected number of LowCardinality rows")
        }
        let indexes: [UInt32]
        switch layout.indexSize {
        case 1: indexes = try reader.readArray(rows, of: UInt8.self).map(UInt32.init)
        case 2: indexes = try reader.readArray(rows, of: UInt16.self).map(UInt32.init)
        case 4: indexes = try reader.readArray(rows)
        default: throw CHError.unsupported("LowCardinality with 64-bit indexes")
        }
        guard indexes.allSatisfy({ $0 < keyCount }) else {
            throw CHError.malformedData("LowCardinality index is out of range")
        }
        return .dictionary(indexes: indexes, keys: keys, isNullable: keyType != type)
    }
}

/// How the server has laid out a column. A sparse one consists of the places and values that are not zero or empty.
///
/// Servers between 22.3 and 23.8 send columns the way they are stored, newer ones only the usual layout.
struct CHLayout {
    /// Marks the number of rows after the last value.
    static let lastGroupFlag: UInt64 = 1 << 62

    let isSparse: Bool
    /// The layouts of the elements of a Tuple.
    let elements: [CHLayout]

    var hasSparse: Bool { isSparse || elements.contains(where: \.hasSparse) }

    init(for type: CHType, reading reader: inout CHWireReader) throws {
        switch try reader.readInteger(UInt8.self) {
        case 0: isSparse = false
        case 1 where type.canBeSparse: isSparse = true
        case let kind: throw CHError.unsupported("Unknown layout \(kind) of a column of type \(type)")
        }
        guard case .tuple(let types) = type else {
            elements = []
            return
        }
        elements = try types.map { try CHLayout(for: $0.type, reading: &reader) }
    }

    /// The places are stored as the numbers of empty rows before each value.
    /// - Returns: 0 for the rows with a value and 1 for the others.
    static func readPlaces(_ rows: Int, _ reader: inout CHWireReader) throws -> [UInt8] {
        // A few bytes can stand for any number of rows, so nothing else would stop a damaged number.
        guard rows <= 1 << 26 else { throw CHError.malformedData("A sparse column with \(rows) rows") }
        var result: [UInt8] = []
        result.reserveCapacity(rows)
        while true {
            let group = try reader.readVarInt()
            let empty = group & ~lastGroupFlag
            let isLast = group & lastGroupFlag != 0
            guard empty <= UInt64(rows - result.count), isLast || empty < UInt64(rows - result.count) else {
                throw CHError.malformedData("A sparse column has more than \(rows) rows")
            }
            result.append(contentsOf: repeatElement(1, count: Int(empty)))
            if isLast { break }
            result.append(0)
        }
        guard result.count == rows else { throw CHError.malformedData("A sparse column has \(result.count) rows, expected \(rows)") }
        return result
    }
}

extension CHType {
    fileprivate var canBeSparse: Bool {
        switch self {
        case .nullable, .lowCardinality, .array, .map, .tuple, .json, .nothing: return false
        // With long values even a few rows could take all memory.
        case .fixedString(let length): return length <= 1 << 10
        default: return true
        }
    }
}

/// The header of LowCardinality data.
struct CHDictionaryLayout {
    private static let globalDictionaryFlag: UInt64 = 1 << 8
    private static let keysFlag: UInt64 = 1 << 9

    /// Size of an index in bytes: 1, 2, 4 or 8.
    let indexSize: Int
    let hasKeys: Bool

    init(header: UInt64) throws(CHError) {
        guard header & Self.globalDictionaryFlag == 0 else {
            throw .unsupported("LowCardinality with a global dictionary is not supported")
        }
        guard header & 0xFF <= 3 else {
            throw .malformedData("Unknown LowCardinality index type: \(header & 0xFF)")
        }
        indexSize = 1 << Int(header & 0xFF)
        hasKeys = header & Self.keysFlag != 0
    }

    static func header(keyCount: Int) -> UInt64 {
        let sizeCode: UInt64 = keyCount <= 1 << 8 ? 0 : (keyCount <= 1 << 16 ? 1 : 2)
        return sizeCode | keysFlag
    }
}

extension CHFixedBytes {
    /// Turns the wire form of UUIDs into the usual byte order and back.
    mutating func reverseHalves() {
        for start in stride(from: 0, to: bytes.count, by: 8) {
            bytes[start..<(start + 8)].reverse()
        }
    }
}

extension CHStorage {
    func write(to writer: inout CHWireWriter, type: CHType) {
        switch self {
        case .int8(let v): writer.writeArray(v)
        case .int16(let v): writer.writeArray(v)
        case .int32(let v): writer.writeArray(v)
        case .int64(let v): writer.writeArray(v)
        case .int128(let v): writer.writeArray(v)
        case .int256(let v): writer.writeArray(v)
        case .uint8(let v): writer.writeArray(v)
        case .uint16(let v): writer.writeArray(v)
        case .uint32(let v): writer.writeArray(v)
        case .uint64(let v): writer.writeArray(v)
        case .uint128(let v): writer.writeArray(v)
        case .uint256(let v): writer.writeArray(v)
        case .float32(let v): writer.writeArray(v)
        case .float64(let v): writer.writeArray(v)
        case .strings(let v): writer.writeStrings(v)
        case .fixed(var v):
            if type == .uuid { v.reverseHalves() }
            writer.writeArray(v.bytes)
        case .nothing(let count): writer.writeArray([UInt8](repeating: UInt8(ascii: "0"), count: count))
        case .nullable(let nulls, let values):
            writer.writeArray(nulls)
            values.write(to: &writer, type: type.unwrapped)
        case .dictionary(let indexes, let keys, _):
            // Nothing at all is written for zero values, which happens inside empty arrays.
            if indexes.isEmpty { return }
            let header = CHDictionaryLayout.header(keyCount: keys.count)
            writer.writeInteger(header)
            writer.writeInteger(UInt64(keys.count))
            keys.write(to: &writer, type: type.unwrapped)
            writer.writeInteger(UInt64(indexes.count))
            switch header & 0xFF {
            case 0: writer.writeArray(indexes.map { UInt8($0) })
            case 1: writer.writeArray(indexes.map { UInt16($0) })
            default: writer.writeArray(indexes)
            }
        case .array(let ends, let values):
            guard case .array(let nested) = type else { return }
            writer.writeArray(ends)
            values.write(to: &writer, type: nested)
        case .map(let ends, let keys, let values):
            guard case .map(let keyType, let valueType) = type else { return }
            writer.writeArray(ends)
            keys.write(to: &writer, type: keyType)
            values.write(to: &writer, type: valueType)
        case .tuple(let count, let elements):
            guard case .tuple(let types) = type else { return }
            if types.isEmpty { writer.writeArray([UInt8](repeating: UInt8(ascii: "0"), count: count)) }
            for (element, elementType) in zip(elements, types) {
                element.write(to: &writer, type: elementType.type)
            }
        }
    }
}
