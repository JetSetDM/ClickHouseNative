/// A column of a block: a name, a ClickHouse type and values stored as a typed array.
public struct CHColumn: Sendable {
    public var name: String
    public let type: CHType
    let storage: CHStorage

    init(name: String = "", type: CHType, storage: CHStorage) {
        self.name = name
        self.type = type
        self.storage = storage
    }

    /// Converts Swift values to a ClickHouse type. Throws if a value does not fit; nothing is rounded to a default.
    public init<T: CHValue>(_ name: String, _ type: CHType, _ values: [T]) throws {
        try type.validate()
        self = try T.build(type, values)
        self.name = name
    }

    /// Creates a Tuple column from its elements. If all of them have names, so does the tuple.
    public init(_ name: String, tuple elements: [CHColumn]) throws {
        let count = elements.first?.count ?? 0
        guard elements.allSatisfy({ $0.count == count }) else {
            throw CHError.invalidValue("The elements of the tuple \(name) have different numbers of rows")
        }
        let isNamed = elements.allSatisfy { !$0.name.isEmpty }
        let types = elements.map { CHType.TupleElement(name: isNamed ? $0.name : nil, $0.type) }
        self.init(name: name, type: .tuple(types), storage: .tuple(count: count, elements.map(\.storage)))
    }

    public var count: Int { storage.count }

    /// All values as an array of a Swift type: `column.values(as: Int?.self)`.
    ///
    /// Throws if some value cannot be represented, for example NULL without an optional type or 300 as `UInt8`.
    public func values<T: CHValue>(as _: T.Type = T.self) throws -> [T] {
        if T.isOptional { return try T.values(in: self) }
        switch storage {
        case .nullable(let nulls, let values):
            guard !nulls.contains(where: { $0 != 0 }) else { throw nullError(T.self) }
            return try CHColumn(name: name, type: type.unwrapped, storage: values).values()
        case .dictionary(let indexes, let keys, let isNullable):
            guard !isNullable || !indexes.contains(0) else { throw nullError(T.self) }
            // The server also sends keys that no row uses, and those may not convert.
            let keyColumn = CHColumn(name: name, type: type.unwrapped, storage: keys)
            var converted = [T?](repeating: nil, count: keys.count)
            return try indexes.map { index in
                if let known = converted[Int(index)] { return known }
                let value = try T.value(in: keyColumn, at: Int(index))
                converted[Int(index)] = value
                return value
            }
        case .nothing(let count):
            // SELECT [] has the type Array(Nothing).
            guard count == 0 else { throw nullError(T.self) }
            return []
        default:
            return try T.values(in: self)
        }
    }

    /// One value as a Swift type.
    public func value<T: CHValue>(at row: Int, as type: T.Type = T.self) throws -> T {
        guard row >= 0, row < count else { throw CHError.invalidValue("Column \(name) has no row \(row), only \(count)") }
        return try uncheckedValue(at: row, as: type)
    }

    /// Requires that the row exists.
    func uncheckedValue<T: CHValue>(at row: Int, as _: T.Type = T.self) throws -> T {
        if T.isOptional { return try T.value(in: self, at: row) }
        switch storage {
        case .nullable(let nulls, let values):
            guard nulls[row] == 0 else { throw nullError(T.self) }
            return try T.value(in: CHColumn(name: name, type: type.unwrapped, storage: values), at: row)
        case .dictionary(let indexes, let keys, let isNullable):
            let index = Int(indexes[row])
            guard !isNullable || index > 0 else { throw nullError(T.self) }
            return try T.value(in: CHColumn(name: name, type: type.unwrapped, storage: keys), at: index)
        case .nothing:
            throw nullError(T.self)
        default:
            return try T.value(in: self, at: row)
        }
    }

    public func isNull(at row: Int) -> Bool {
        switch storage {
        case .nullable(let nulls, _): return nulls[row] != 0
        case .dictionary(let indexes, _, let isNullable): return isNullable && indexes[row] == 0
        case .nothing: return true
        default: return false
        }
    }

    /// The elements of a Tuple column as columns of their own. Empty for other types.
    public var elements: [CHColumn] {
        guard case .tuple(let types) = type, case .tuple(_, let storages) = storage else { return [] }
        return zip(types, storages).map { CHColumn(name: $0.name ?? "", type: $0.type, storage: $1) }
    }

    func nullError(_ type: Any.Type) -> CHError {
        .invalidValue("Column \(name) contains NULL; read it as \(type)?")
    }

    func mismatch(_ type: Any.Type) -> CHError {
        .invalidValue("Column \(name) of type \(self.type) cannot be read as \(type)")
    }

    func doesNotFit(_ value: Any, _ type: Any.Type) -> CHError {
        .invalidValue("Value \(value) of column \(name) does not fit \(type)")
    }
}

// MARK: - Nested rows

extension CHColumn {
    /// The nested column of an Array and the range of its rows that belongs to `row`.
    func arrayElements(at row: Int) -> (column: CHColumn, range: Range<Int>)? {
        guard case .array(let type) = type, case .array(let ends, let values) = storage else { return nil }
        return (CHColumn(name: name, type: type, storage: values), Self.range(ends, row))
    }

    func mapEntries(at row: Int) -> (keys: CHColumn, values: CHColumn, range: Range<Int>)? {
        guard case .map(let keyType, let valueType) = type, case .map(let ends, let keys, let values) = storage else { return nil }
        return (
            CHColumn(name: name, type: keyType, storage: keys),
            CHColumn(name: name, type: valueType, storage: values),
            Self.range(ends, row)
        )
    }

    static func range(_ ends: [Int], _ row: Int) -> Range<Int> {
        (row == 0 ? 0 : ends[row - 1])..<ends[row]
    }

    /// Follows Nullable and LowCardinality to the column that holds the value of `row`. Returns nil for NULL.
    func resolved(_ row: Int) -> (column: CHColumn, row: Int)? {
        guard !isNull(at: row) else { return nil }
        switch storage {
        case .nullable(_, let values): return (CHColumn(name: name, type: type.unwrapped, storage: values), row)
        case .dictionary(let indexes, let keys, _):
            return (CHColumn(name: name, type: type.unwrapped, storage: keys), Int(indexes[row]))
        default: return (self, row)
        }
    }

    func slice(_ rows: Range<Int>) -> CHColumn {
        rows == 0..<count ? self : CHColumn(name: name, type: type, storage: storage.slice(rows))
    }
}
