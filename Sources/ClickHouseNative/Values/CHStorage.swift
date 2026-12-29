import Foundation

/// Values of a String or JSON column: all bytes in one array and the end of every string.
struct CHStrings: Sendable, Equatable {
    var bytes: [UInt8] = []
    var ends: [Int] = []

    var count: Int { ends.count }

    func range(_ index: Int) -> Range<Int> {
        (index == 0 ? 0 : ends[index - 1])..<ends[index]
    }

    mutating func append(_ text: String) {
        bytes.append(contentsOf: text.utf8)
        ends.append(bytes.count)
    }

    mutating func append(_ value: some Collection<UInt8>) {
        bytes.append(contentsOf: value)
        ends.append(bytes.count)
    }

    /// Returns nil if the bytes are not valid UTF-8.
    func string(_ index: Int) -> String? {
        let range = range(index)
        return bytes.withUnsafeBufferPointer { String(validating: UnsafeBufferPointer(rebasing: $0[range]), as: UTF8.self) }
    }
}

/// Values of the same length in bytes: FixedString, UUID and IPv6.
struct CHFixedBytes: Sendable, Equatable {
    var bytes: [UInt8]
    let length: Int

    var count: Int { bytes.count / length }

    func range(_ index: Int) -> Range<Int> {
        (index * length)..<((index + 1) * length)
    }
}

/// The values of a column, laid out like in the native protocol so that they can be copied in bulk.
///
/// The storage knows only the physical layout. What the numbers mean is defined by the `CHType` next to it:
/// `Date` and `UInt16` are both `uint16`, `Decimal(9, 2)` is `int32`.
indirect enum CHStorage: Sendable {
    case int8([Int8]), int16([Int16]), int32([Int32]), int64([Int64]), int128([Int128]), int256([CHInt256])
    case uint8([UInt8]), uint16([UInt16]), uint32([UInt32]), uint64([UInt64]), uint128([UInt128]), uint256([CHUInt256])
    case float32([Float]), float64([Double])
    case strings(CHStrings)
    case fixed(CHFixedBytes)
    case nothing(Int)
    /// A non-zero byte marks a NULL. The value under it is a placeholder.
    case nullable(nulls: [UInt8], CHStorage)
    /// Every row refers to one of the distinct values. If the column is nullable, value 0 stands for NULL.
    case dictionary(indexes: [UInt32], keys: CHStorage, isNullable: Bool)
    /// `ends` are the positions in the nested values where the rows end.
    case array(ends: [Int], CHStorage)
    case map(ends: [Int], keys: CHStorage, values: CHStorage)
    case tuple(count: Int, [CHStorage])

    var count: Int {
        switch self {
        case .int8(let v): return v.count
        case .int16(let v): return v.count
        case .int32(let v): return v.count
        case .int64(let v): return v.count
        case .int128(let v): return v.count
        case .int256(let v): return v.count
        case .uint8(let v): return v.count
        case .uint16(let v): return v.count
        case .uint32(let v): return v.count
        case .uint64(let v): return v.count
        case .uint128(let v): return v.count
        case .uint256(let v): return v.count
        case .float32(let v): return v.count
        case .float64(let v): return v.count
        case .strings(let v): return v.count
        case .fixed(let v): return v.count
        case .nothing(let count), .tuple(let count, _): return count
        case .nullable(let nulls, _): return nulls.count
        case .dictionary(let indexes, _, _): return indexes.count
        case .array(let ends, _), .map(let ends, _, _): return ends.count
        }
    }
}

extension CHType {
    /// Storage without rows, for a column of an empty block.
    func emptyStorage() -> CHStorage {
        switch self {
        case .bool, .uint8: return .uint8([])
        case .int8, .enum8: return .int8([])
        case .int16, .enum16: return .int16([])
        case .int32, .date32: return .int32([])
        case .int64, .dateTime64: return .int64([])
        case .int128: return .int128([])
        case .int256: return .int256([])
        case .uint16, .date: return .uint16([])
        case .uint32, .dateTime, .ipv4: return .uint32([])
        case .uint64: return .uint64([])
        case .uint128: return .uint128([])
        case .uint256: return .uint256([])
        case .float32: return .float32([])
        case .float64: return .float64([])
        case .decimal(let precision, _):
            switch precision {
            case ...9: return .int32([])
            case ...18: return .int64([])
            case ...38: return .int128([])
            default: return .int256([])
            }
        case .string, .json: return .strings(CHStrings())
        case .fixedString(let length): return .fixed(CHFixedBytes(bytes: [], length: length))
        case .uuid, .ipv6: return .fixed(CHFixedBytes(bytes: [], length: 16))
        case .nothing: return .nothing(0)
        case .nullable(let type): return .nullable(nulls: [], type.emptyStorage())
        case .lowCardinality(.nullable(let type)): return .dictionary(indexes: [], keys: type.emptyStorage(), isNullable: true)
        case .lowCardinality(let type): return .dictionary(indexes: [], keys: type.emptyStorage(), isNullable: false)
        case .array(let type): return .array(ends: [], type.emptyStorage())
        case .map(let key, let value): return .map(ends: [], keys: key.emptyStorage(), values: value.emptyStorage())
        case .tuple(let elements): return .tuple(count: 0, elements.map { $0.type.emptyStorage() })
        }
    }
}

// MARK: - Building columns with NULLs

extension CHStorage {
    /// Spreads the values over the rows where `nulls` is zero and puts placeholders into the others.
    func spread(over nulls: [UInt8], type: CHType) -> CHStorage {
        func fill<T>(_ values: [T], _ placeholder: T) -> [T] {
            var next = values.makeIterator()
            return nulls.map { $0 == 0 ? next.next()! : placeholder }
        }
        func fill(ends: [Int]) -> [Int] {
            var next = ends.makeIterator()
            var last = 0
            return nulls.map { null in
                if null == 0 { last = next.next()! }
                return last
            }
        }
        // ClickHouse ignores a value under NULL, but an Enum should still hold one of its own numbers.
        let enumValue: Int16
        switch type {
        case .enum8(let cases), .enum16(let cases): enumValue = cases.first?.value ?? 0
        default: enumValue = 0
        }
        switch self {
        case .int8(let v): return .int8(fill(v, Int8(enumValue)))
        case .int16(let v): return .int16(fill(v, enumValue))
        case .int32(let v): return .int32(fill(v, 0))
        case .int64(let v): return .int64(fill(v, 0))
        case .int128(let v): return .int128(fill(v, 0))
        case .int256(let v): return .int256(fill(v, 0))
        case .uint8(let v): return .uint8(fill(v, 0))
        case .uint16(let v): return .uint16(fill(v, 0))
        case .uint32(let v): return .uint32(fill(v, 0))
        case .uint64(let v): return .uint64(fill(v, 0))
        case .uint128(let v): return .uint128(fill(v, 0))
        case .uint256(let v): return .uint256(fill(v, 0))
        case .float32(let v): return .float32(fill(v, 0))
        case .float64(let v): return .float64(fill(v, 0))
        case .strings(let v):
            guard case .json = type else { return .strings(CHStrings(bytes: v.bytes, ends: fill(ends: v.ends))) }
            // The server parses the text under NULL too, so it has to be an object.
            var result = CHStrings()
            var next = 0
            for null in nulls {
                if null == 0 {
                    result.append(v.bytes[v.range(next)])
                    next += 1
                } else {
                    result.append("{}")
                }
            }
            return .strings(result)
        case .fixed(let v):
            var result = [UInt8](repeating: 0, count: nulls.count * v.length)
            var next = 0
            for (row, null) in nulls.enumerated() where null == 0 {
                result.replaceSubrange((row * v.length)..<((row + 1) * v.length), with: v.bytes[v.range(next)])
                next += 1
            }
            return .fixed(CHFixedBytes(bytes: result, length: v.length))
        case .nothing: return .nothing(nulls.count)
        case .array(let ends, let values): return .array(ends: fill(ends: ends), values)
        case .map(let ends, let keys, let values): return .map(ends: fill(ends: ends), keys: keys, values: values)
        case .tuple(_, let elements):
            guard case .tuple(let types) = type else { return self }
            return .tuple(count: nulls.count, zip(elements, types).map { $0.spread(over: nulls, type: $1.type) })
        case .nullable(let inner, let values):
            return .nullable(nulls: fill(inner, 1), values.spread(over: nulls, type: type.unwrapped))
        case .dictionary(let indexes, let keys, let isNullable):
            return .dictionary(indexes: fill(indexes, 0), keys: keys, isNullable: isNullable)
        }
    }
}

// MARK: - Dictionary encoding

extension CHStorage {
    /// Turns plain values into a LowCardinality column. A nullable column gets value 0 for NULL.
    func dictionaryEncoded() throws(CHError) -> CHStorage {
        var values = self
        var nulls: [UInt8]?
        if case .nullable(let flags, let nested) = self {
            values = nested
            nulls = flags
        }

        func encode<T: Hashable>(_ source: [T], _ placeholder: T) -> (indexes: [UInt32], keys: [T]) {
            encode(count: source.count, placeholder: placeholder) { source[$0] }
        }
        func encode<T: Hashable>(count: Int, placeholder: T, _ value: (Int) -> T) -> (indexes: [UInt32], keys: [T]) {
            var keys = nulls == nil ? [] : [placeholder]
            var known: [T: UInt32] = [:]
            var indexes: [UInt32] = []
            indexes.reserveCapacity(count)
            for row in 0..<count {
                if let nulls, nulls[row] != 0 {
                    indexes.append(0)
                    continue
                }
                let key = value(row)
                if let index = known[key] {
                    indexes.append(index)
                } else {
                    let index = UInt32(keys.count)
                    known[key] = index
                    indexes.append(index)
                    keys.append(key)
                }
            }
            return (indexes, keys)
        }
        func column<T>(_ encoded: (indexes: [UInt32], keys: [T]), _ wrap: ([T]) -> CHStorage) -> CHStorage {
            .dictionary(indexes: encoded.indexes, keys: wrap(encoded.keys), isNullable: nulls != nil)
        }

        switch values {
        case .int8(let v): return column(encode(v, 0), CHStorage.int8)
        case .int16(let v): return column(encode(v, 0), CHStorage.int16)
        case .int32(let v): return column(encode(v, 0), CHStorage.int32)
        case .int64(let v): return column(encode(v, 0), CHStorage.int64)
        case .int128(let v): return column(encode(v, 0), CHStorage.int128)
        case .int256(let v): return column(encode(v, 0), CHStorage.int256)
        case .uint8(let v): return column(encode(v, 0), CHStorage.uint8)
        case .uint16(let v): return column(encode(v, 0), CHStorage.uint16)
        case .uint32(let v): return column(encode(v, 0), CHStorage.uint32)
        case .uint64(let v): return column(encode(v, 0), CHStorage.uint64)
        case .uint128(let v): return column(encode(v, 0), CHStorage.uint128)
        case .uint256(let v): return column(encode(v, 0), CHStorage.uint256)
        case .float32(let v): return column(encode(v.map(\.bitPattern), 0)) { .float32($0.map { Float(bitPattern: $0) }) }
        case .float64(let v): return column(encode(v.map(\.bitPattern), 0)) { .float64($0.map { Double(bitPattern: $0) }) }
        case .strings(let v):
            return v.bytes.withUnsafeBytes { bytes in
                let empty = CHByteKey(bytes: UnsafeRawBufferPointer(rebasing: bytes[0..<0]))
                let encoded = encode(count: v.count, placeholder: empty) { CHByteKey(bytes: UnsafeRawBufferPointer(rebasing: bytes[v.range($0)])) }
                return column(encoded) { keys in
                    var result = CHStrings()
                    for key in keys { result.append(key.bytes) }
                    return .strings(result)
                }
            }
        case .fixed(let v):
            let zeros = [UInt8](repeating: 0, count: v.length)
            return v.bytes.withUnsafeBytes { bytes in
                zeros.withUnsafeBytes { zeros in
                    let encoded = encode(count: v.count, placeholder: CHByteKey(bytes: zeros)) {
                        CHByteKey(bytes: UnsafeRawBufferPointer(rebasing: bytes[v.range($0)]))
                    }
                    return column(encoded) { .fixed(CHFixedBytes(bytes: $0.flatMap { Array($0.bytes) }, length: v.length)) }
                }
            }
        case .nothing, .nullable, .dictionary, .array, .map, .tuple:
            throw .invalidValue("LowCardinality cannot hold composite values")
        }
    }
}

/// Compares bytes in place, so that looking up a string does not copy it.
private struct CHByteKey: Hashable {
    let bytes: UnsafeRawBufferPointer

    static func == (left: CHByteKey, right: CHByteKey) -> Bool {
        left.bytes.elementsEqual(right.bytes)
    }

    func hash(into hasher: inout Hasher) {
        hasher.combine(bytes: bytes)
    }
}
