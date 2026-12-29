// Picking rows out of a column.

extension CHStorage {
    /// The values of the given rows, in this order.
    func gather(_ rows: [Int]) -> CHStorage {
        func pick<T>(_ values: [T]) -> [T] { rows.map { values[$0] } }
        func nested(_ ends: [Int]) -> (ends: [Int], rows: [Int]) {
            var newEnds: [Int] = [], newRows: [Int] = []
            newEnds.reserveCapacity(rows.count)
            for row in rows {
                newRows.append(contentsOf: CHColumn.range(ends, row))
                newEnds.append(newRows.count)
            }
            return (newEnds, newRows)
        }
        switch self {
        case .int8(let v): return .int8(pick(v))
        case .int16(let v): return .int16(pick(v))
        case .int32(let v): return .int32(pick(v))
        case .int64(let v): return .int64(pick(v))
        case .int128(let v): return .int128(pick(v))
        case .int256(let v): return .int256(pick(v))
        case .uint8(let v): return .uint8(pick(v))
        case .uint16(let v): return .uint16(pick(v))
        case .uint32(let v): return .uint32(pick(v))
        case .uint64(let v): return .uint64(pick(v))
        case .uint128(let v): return .uint128(pick(v))
        case .uint256(let v): return .uint256(pick(v))
        case .float32(let v): return .float32(pick(v))
        case .float64(let v): return .float64(pick(v))
        case .strings(let v):
            var result = CHStrings()
            result.ends.reserveCapacity(rows.count)
            for row in rows { result.append(v.bytes[v.range(row)]) }
            return .strings(result)
        case .fixed(let v): return .fixed(CHFixedBytes(bytes: rows.flatMap { v.bytes[v.range($0)] }, length: v.length))
        case .nothing: return .nothing(rows.count)
        case .nullable(let nulls, let values): return .nullable(nulls: pick(nulls), values.gather(rows))
        case .dictionary(let indexes, let keys, let isNullable):
            return CHStorage.dictionary(indexes: pick(indexes), keys: keys, isNullable: isNullable).withoutUnusedKeys()
        case .array(let ends, let values):
            let picked = nested(ends)
            return .array(ends: picked.ends, values.gather(picked.rows))
        case .map(let ends, let keys, let values):
            let picked = nested(ends)
            return .map(ends: picked.ends, keys: keys.gather(picked.rows), values: values.gather(picked.rows))
        case .tuple(_, let elements): return .tuple(count: rows.count, elements.map { $0.gather(rows) })
        }
    }

    func slice(_ rows: Range<Int>) -> CHStorage {
        func shift(_ ends: [Int]) -> (ends: [Int], nested: Range<Int>) {
            let start = rows.lowerBound == 0 ? 0 : ends[rows.lowerBound - 1]
            let result = ends[rows].map { $0 - start }
            return (result, start..<(start + (result.last ?? 0)))
        }
        switch self {
        case .int8(let v): return .int8(Array(v[rows]))
        case .int16(let v): return .int16(Array(v[rows]))
        case .int32(let v): return .int32(Array(v[rows]))
        case .int64(let v): return .int64(Array(v[rows]))
        case .int128(let v): return .int128(Array(v[rows]))
        case .int256(let v): return .int256(Array(v[rows]))
        case .uint8(let v): return .uint8(Array(v[rows]))
        case .uint16(let v): return .uint16(Array(v[rows]))
        case .uint32(let v): return .uint32(Array(v[rows]))
        case .uint64(let v): return .uint64(Array(v[rows]))
        case .uint128(let v): return .uint128(Array(v[rows]))
        case .uint256(let v): return .uint256(Array(v[rows]))
        case .float32(let v): return .float32(Array(v[rows]))
        case .float64(let v): return .float64(Array(v[rows]))
        case .strings(let v):
            let (ends, bytes) = shift(v.ends)
            return .strings(CHStrings(bytes: Array(v.bytes[bytes]), ends: ends))
        case .fixed(let v):
            let bytes = v.bytes[(rows.lowerBound * v.length)..<(rows.upperBound * v.length)]
            return .fixed(CHFixedBytes(bytes: Array(bytes), length: v.length))
        case .nothing: return .nothing(rows.count)
        case .nullable(let nulls, let values): return .nullable(nulls: Array(nulls[rows]), values.slice(rows))
        case .dictionary(let indexes, let keys, let isNullable):
            return CHStorage.dictionary(indexes: Array(indexes[rows]), keys: keys, isNullable: isNullable).withoutUnusedKeys()
        case .array(let ends, let values):
            let (ends, nested) = shift(ends)
            return .array(ends: ends, values.slice(nested))
        case .map(let ends, let keys, let values):
            let (ends, nested) = shift(ends)
            return .map(ends: ends, keys: keys.slice(nested), values: values.slice(nested))
        case .tuple(_, let elements): return .tuple(count: rows.count, elements.map { $0.slice(rows) })
        }
    }

    /// A few rows of a big LowCardinality column should not carry its whole dictionary around.
    private func withoutUnusedKeys() -> CHStorage {
        guard case .dictionary(let indexes, let keys, let isNullable) = self, indexes.count < keys.count else { return self }
        var used: [Int] = isNullable ? [0] : []
        var positions: [UInt32: UInt32] = isNullable ? [0: 0] : [:]
        let newIndexes = indexes.map { index in
            if let known = positions[index] { return known }
            let position = UInt32(used.count)
            positions[index] = position
            used.append(Int(index))
            return position
        }
        return .dictionary(indexes: newIndexes, keys: keys.gather(used), isNullable: isNullable)
    }

    /// Size of the values in memory, roughly.
    var byteCount: Int {
        switch self {
        case .int8, .uint8: return count
        case .int16, .uint16: return count * 2
        case .int32, .uint32, .float32: return count * 4
        case .int64, .uint64, .float64: return count * 8
        case .int128, .uint128: return count * 16
        case .int256, .uint256: return count * 32
        case .strings(let v): return v.bytes.count + v.ends.count * 8
        case .fixed(let v): return v.bytes.count
        case .nothing: return 0
        case .nullable(let nulls, let values): return nulls.count + values.byteCount
        case .dictionary(let indexes, let keys, _): return indexes.count * 4 + keys.byteCount
        case .array(let ends, let values): return ends.count * 8 + values.byteCount
        case .map(let ends, let keys, let values): return ends.count * 8 + keys.byteCount + values.byteCount
        case .tuple(_, let elements): return elements.reduce(0) { $0 + $1.byteCount }
        }
    }
}
