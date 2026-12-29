import Foundation

/// One row of a result.
public struct CHRow: Sendable {
    let block: CHBlock
    let index: Int

    public var columnNames: [String] { block.names.names }

    /// The value of a column as a Swift type: `try row.value("id", as: UInt64.self)`.
    public func value<T: CHValue>(_ name: String, as _: T.Type = T.self) throws -> T {
        guard let column = block.names.index(of: name) else {
            throw CHError.invalidValue("No column named \(name); there are \(block.names.list)")
        }
        return try block.columns[column].uncheckedValue(at: index)
    }

    public func value<T: CHValue>(at column: Int, as _: T.Type = T.self) throws -> T {
        guard block.columns.indices.contains(column) else {
            throw CHError.invalidValue("No column \(column), there are \(block.columns.count)")
        }
        return try block.columns[column].uncheckedValue(at: index)
    }

    /// The value in its natural Swift type, nil for NULL or an unknown column. Meant for printing and exploring;
    /// use `value(_:as:)` or `decode` when the type is known.
    public subscript(name: String) -> (any Sendable)? {
        block.names.index(of: name).flatMap { self[$0] }
    }

    public subscript(column: Int) -> (any Sendable)? {
        block.columns.indices.contains(column) ? block.columns[column].naturalValue(at: index) : nil
    }

    /// Decodes a model by matching its properties to column names (`userName` also matches `user_name`).
    /// Scalars, arrays and dictionaries are decoded from the first column.
    public func decode<T: Decodable>(_ type: T.Type = T.self) throws -> T {
        try decode(type, isScalar: isRead(fromOneColumn: T.self))
    }

    /// The check is slow compared to the rest, so whoever decodes many rows does it once.
    func decode<T: Decodable>(_ type: T.Type, isScalar: Bool) throws -> T {
        if isScalar, let first = block.columns.first { return try decodeElement(first, index, as: type, at: []) }
        return try T(from: CHRowDecoder(row: self))
    }
}

extension CHColumn {
    func naturalValue(at row: Int) -> (any Sendable)? {
        guard let (column, row) = resolved(row) else { return nil }
        func value<T: CHValue>(_: T.Type) -> T? { try? T.value(in: column, at: row) }
        switch column.type {
        case .bool: return value(Bool.self)
        case .int8: return value(Int8.self)
        case .int16: return value(Int16.self)
        case .int32: return value(Int32.self)
        case .int64: return value(Int64.self)
        case .int128: return value(Int128.self)
        case .int256: return value(CHInt256.self)
        case .uint8: return value(UInt8.self)
        case .uint16: return value(UInt16.self)
        case .uint32: return value(UInt32.self)
        case .uint64: return value(UInt64.self)
        case .uint128: return value(UInt128.self)
        case .uint256: return value(CHUInt256.self)
        case .float32: return value(Float.self)
        case .float64: return value(Double.self)
        case .decimal: return value(CHDecimal.self)
        case .string: return value(String.self) ?? value(Data.self)
        case .fixedString: return value(Data.self)
        case .json, .enum8, .enum16, .ipv4, .ipv6: return value(String.self)
        case .uuid: return value(UUID.self)
        case .date, .date32, .dateTime, .dateTime64: return value(Date.self)
        case .array:
            return column.arrayElements(at: row).map { nested, range in range.map { nested.naturalValue(at: $0) } }
        case .tuple: return column.elements.map { $0.naturalValue(at: row) }
        case .map:
            return column.mapEntries(at: row).map { keys, values, range in
                range.map { (key: keys.naturalValue(at: $0), value: values.naturalValue(at: $0)) }
            }
        case .nothing, .nullable, .lowCardinality: return nil
        }
    }
}
