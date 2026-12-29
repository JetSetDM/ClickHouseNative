import Foundation

/// A Swift type that ClickHouse values can be read into and inserted from.
///
/// The standard types already conform. An enum with a raw value needs only `extension Status: CHValue {}`.
/// For other types, delegate to a type that conforms: read it with `column.value(at:)` and write it with
/// `CHColumn(name, type, values)`.
public protocol CHValue: Sendable {
    /// Reads one value. The column is never Nullable or LowCardinality unless the type is an optional.
    static func value(in column: CHColumn, at row: Int) throws -> Self
    /// Reads the whole column. The default implementation reads the rows one by one.
    static func values(in column: CHColumn) throws -> [Self]
    /// Creates a column of the given type, which is never Nullable or LowCardinality unless this is an optional.
    static func column(of type: CHType, _ values: [Self]) throws -> CHColumn
    /// True only for `Optional`.
    static var isOptional: Bool { get }
}

extension CHValue {
    public static func values(in column: CHColumn) throws -> [Self] {
        try (0..<column.count).map { try value(in: column, at: $0) }
    }

    public static var isOptional: Bool { false }

    /// Handles Nullable and LowCardinality, so that the conforming types don't have to.
    static func build(_ type: CHType, _ values: [Self]) throws -> CHColumn {
        switch type {
        case .lowCardinality(let nested):
            return CHColumn(type: type, storage: try build(nested, values).storage.dictionaryEncoded())
        case .nullable(let nested) where !isOptional:
            let storage = try column(of: nested, values).storage
            return CHColumn(type: type, storage: .nullable(nulls: [UInt8](repeating: 0, count: values.count), storage))
        default:
            return try column(of: type, values)
        }
    }

    static func cannotStore(_ type: CHType) -> CHError {
        .invalidValue("\(Self.self) values cannot be inserted into a column of type \(type)")
    }

    static func cannotStore(_ value: some Any, _ type: CHType, at row: Int) -> CHError {
        .invalidValue("Value \(value) at row \(row) does not fit the column type \(type)")
    }
}

extension CHValue where Self: RawRepresentable, RawValue: CHValue {
    public static func value(in column: CHColumn, at row: Int) throws -> Self {
        let raw = try column.value(at: row, as: RawValue.self)
        guard let value = Self(rawValue: raw) else { throw column.doesNotFit(raw, Self.self) }
        return value
    }

    public static func column(of type: CHType, _ values: [Self]) throws -> CHColumn {
        try RawValue.build(type, values.map(\.rawValue))
    }
}

// MARK: - Optional

extension Optional: CHValue where Wrapped: CHValue {
    public static var isOptional: Bool { true }

    public static func value(in column: CHColumn, at row: Int) throws -> Self {
        column.isNull(at: row) ? nil : try column.uncheckedValue(at: row, as: Wrapped.self)
    }

    public static func values(in column: CHColumn) throws -> [Self] {
        switch column.storage {
        case .nullable(let nulls, let values):
            let nested = CHColumn(name: column.name, type: column.type.unwrapped, storage: values)
            // Values under NULL are placeholders and may not convert, so convert only the others.
            guard nulls.contains(where: { $0 != 0 }) else { return try nested.values(as: Wrapped.self) }
            return try nulls.indices.map { nulls[$0] == 0 ? try nested.uncheckedValue(at: $0, as: Wrapped.self) : nil }
        case .dictionary(let indexes, let keys, true):
            let keyColumn = CHColumn(name: column.name, type: column.type.unwrapped, storage: keys)
            var converted = [Wrapped?](repeating: nil, count: keys.count)
            return try indexes.map { index in
                if index == 0 { return nil }
                if let known = converted[Int(index)] { return known }
                let value = try Wrapped.value(in: keyColumn, at: Int(index))
                converted[Int(index)] = value
                return value
            }
        case .nothing(let count):
            return [Self](repeating: nil, count: count)
        default:
            return try column.values(as: Wrapped.self)
        }
    }

    public static func column(of type: CHType, _ values: [Self]) throws -> CHColumn {
        switch type {
        case .nullable(let nested):
            let nulls = values.map { UInt8($0 == nil ? 1 : 0) }
            let present = values.compactMap { $0 }
            var storage = present.isEmpty ? nested.emptyStorage() : try Wrapped.build(nested, present).storage
            if storage.count < values.count { storage = storage.spread(over: nulls, type: nested) }
            return CHColumn(type: type, storage: .nullable(nulls: nulls, storage))
        case .nothing where values.allSatisfy({ $0 == nil }):
            return CHColumn(type: type, storage: .nothing(values.count))
        default:
            let present = values.compactMap { $0 }
            guard present.count == values.count else {
                let row = values.firstIndex { $0 == nil } ?? 0
                throw CHError.invalidValue("nil at row \(row), but the column type \(type) is not Nullable")
            }
            return try Wrapped.build(type, present)
        }
    }
}

// MARK: - Collections

/// Array columns, and Tuple columns whose elements all have the same Swift type.
extension Array: CHValue where Element: CHValue {
    public static func value(in column: CHColumn, at row: Int) throws -> Self {
        if case .tuple = column.type { return try column.elements.map { try $0.uncheckedValue(at: row) } }
        guard let (nested, range) = column.arrayElements(at: row) else { throw column.mismatch(Self.self) }
        return try nested.slice(range).values()
    }

    public static func values(in column: CHColumn) throws -> [Self] {
        if case .tuple = column.type { return try (0..<column.count).map { try value(in: column, at: $0) } }
        guard case .array(let type) = column.type, case .array(let ends, let storage) = column.storage else {
            throw column.mismatch(Self.self)
        }
        let nested = try CHColumn(name: column.name, type: type, storage: storage).values(as: Element.self)
        return ends.indices.map { Array(nested[CHColumn.range(ends, $0)]) }
    }

    public static func column(of type: CHType, _ values: [Self]) throws -> CHColumn {
        if case .tuple(let elements) = type {
            if let row = values.firstIndex(where: { $0.count != elements.count }) {
                throw CHError.invalidValue("\(values[row].count) elements at row \(row), the column type is \(type)")
            }
            let storages = try elements.indices.map { index in
                try Element.build(elements[index].type, values.map { $0[index] }).storage
            }
            return CHColumn(type: type, storage: .tuple(count: values.count, storages))
        }
        guard case .array(let nested) = type else { throw cannotStore(type) }
        var end = 0
        let ends = values.map { value in
            end += value.count
            return end
        }
        return CHColumn(type: type, storage: .array(ends: ends, try Element.build(nested, values.flatMap { $0 }).storage))
    }
}

extension Dictionary: CHValue where Key: CHValue, Value: CHValue {
    /// Throws if a key repeats, which ClickHouse allows. Read such a column as `CHPairs`.
    public static func value(in column: CHColumn, at row: Int) throws -> Self {
        try CHPairs<Key, Value>.value(in: column, at: row).dictionary(column: column.name)
    }

    public static func values(in column: CHColumn) throws -> [Self] {
        try CHPairs<Key, Value>.values(in: column).map { try $0.dictionary(column: column.name) }
    }

    public static func column(of type: CHType, _ values: [Self]) throws -> CHColumn {
        try CHPairs<Key, Value>.column(of: type, values.map { CHPairs($0.map { ($0.key, $0.value) }) })
    }
}

/// The entries of a Map in their order, with repeated keys if there are any.
public struct CHPairs<Key: CHValue, Value: CHValue>: CHValue {
    public var entries: [(key: Key, value: Value)]

    public init(_ entries: [(Key, Value)]) {
        self.entries = entries.map { (key: $0.0, value: $0.1) }
    }

    public static func value(in column: CHColumn, at row: Int) throws -> Self {
        guard let (keys, values, range) = column.mapEntries(at: row) else { throw column.mismatch(Self.self) }
        return Self(Array(zip(try keys.slice(range).values(as: Key.self), try values.slice(range).values(as: Value.self))))
    }

    public static func values(in column: CHColumn) throws -> [Self] {
        guard case .map(let keyType, let valueType) = column.type,
              case .map(let ends, let keys, let values) = column.storage else { throw column.mismatch(Self.self) }
        let allKeys = try CHColumn(name: column.name, type: keyType, storage: keys).values(as: Key.self)
        let allValues = try CHColumn(name: column.name, type: valueType, storage: values).values(as: Value.self)
        return ends.indices.map { row in
            Self(CHColumn.range(ends, row).map { (allKeys[$0], allValues[$0]) })
        }
    }

    public static func column(of type: CHType, _ values: [Self]) throws -> CHColumn {
        guard case .map(let keyType, let valueType) = type else { throw cannotStore(type) }
        var end = 0
        let ends = values.map { value in
            end += value.entries.count
            return end
        }
        let entries = values.flatMap(\.entries)
        return CHColumn(type: type, storage: .map(
            ends: ends,
            keys: try Key.build(keyType, entries.map(\.key)).storage,
            values: try Value.build(valueType, entries.map(\.value)).storage
        ))
    }
}

extension CHPairs where Key: Hashable {
    func dictionary(column: String) throws -> [Key: Value] {
        var result: [Key: Value] = [:]
        result.reserveCapacity(entries.count)
        for (key, value) in entries where result.updateValue(value, forKey: key) != nil {
            throw CHError.invalidValue("Key \(key) repeats in a map of column \(column); read it as CHPairs")
        }
        return result
    }
}

/// Alternating keys and values, like Swift encodes dictionaries.
extension CHPairs: Codable where Key: Codable, Value: Codable {
    public init(from decoder: any Decoder) throws {
        var container = try decoder.unkeyedContainer()
        entries = []
        while !container.isAtEnd {
            entries.append((key: try container.decode(Key.self), value: try container.decode(Value.self)))
        }
    }

    public func encode(to encoder: any Encoder) throws {
        var container = encoder.unkeyedContainer()
        for (key, value) in entries {
            try container.encode(key)
            try container.encode(value)
        }
    }
}

extension CHPairs: Equatable where Key: Equatable, Value: Equatable {
    public static func == (left: Self, right: Self) -> Bool {
        left.entries.elementsEqual(right.entries) { $0 == $1 }
    }
}

/// The value of a Point column. Ring is `[CHPoint]`, Polygon is `[[CHPoint]]`.
public struct CHPoint: CHValue, Codable, Hashable {
    public var x: Double
    public var y: Double

    public init(x: Double, y: Double) {
        self.x = x
        self.y = y
    }

    public static func value(in column: CHColumn, at row: Int) throws -> CHPoint {
        let elements = column.elements
        guard elements.count == 2 else { throw column.mismatch(Self.self) }
        return CHPoint(x: try elements[0].uncheckedValue(at: row), y: try elements[1].uncheckedValue(at: row))
    }

    public static func column(of type: CHType, _ values: [CHPoint]) throws -> CHColumn {
        try [Double].column(of: type, values.map { [$0.x, $0.y] })
    }
}
