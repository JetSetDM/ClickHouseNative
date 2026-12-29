import Foundation

/// Decodes a row as a model keyed by column names.
struct CHRowDecoder: Decoder {
    let row: CHRow
    var codingPath: [any CodingKey] { [] }
    var userInfo: [CodingUserInfoKey: Any] { [:] }

    func container<Key: CodingKey>(keyedBy type: Key.Type) throws -> KeyedDecodingContainer<Key> {
        KeyedDecodingContainer(CHFieldsContainer<Key>(base: self, fields: row.block.columns, names: row.block.names, row: row.index))
    }

    func unkeyedContainer() throws -> any UnkeyedDecodingContainer {
        try firstColumn().unkeyedContainer()
    }

    func singleValueContainer() throws -> any SingleValueDecodingContainer {
        try firstColumn().singleValueContainer()
    }

    private func firstColumn() throws -> CHElementDecoder {
        guard let first = row.block.columns.first else {
            throw DecodingError.valueNotFound(Any.self, .init(codingPath: [], debugDescription: "The result has no columns"))
        }
        return CHElementDecoder(column: first, row: row.index, codingPath: [])
    }
}

/// Decodes one value of a column: a scalar, an Array or Tuple, a named Tuple as a model, or a Map as a dictionary.
private struct CHElementDecoder: Decoder {
    let column: CHColumn
    let row: Int
    let codingPath: [any CodingKey]
    var userInfo: [CodingUserInfoKey: Any] { [:] }

    func container<Key: CodingKey>(keyedBy type: Key.Type) throws -> KeyedDecodingContainer<Key> {
        guard let (column, row) = column.resolved(row) else { throw notFound([String: Any].self) }
        if let (keys, values, range) = column.mapEntries(at: row) {
            var rows: [String: Int] = [:]
            for entry in range {
                guard let name = keys.keyName(at: entry) else { throw mismatch([String: Any].self) }
                guard rows.updateValue(entry, forKey: name) == nil else {
                    throw DecodingError.dataCorrupted(.init(codingPath: codingPath, debugDescription: "Key \(name) repeats in a map"))
                }
            }
            return KeyedDecodingContainer(CHMapContainer<Key>(base: self, values: values, rows: rows))
        }
        let elements = column.elements
        guard !elements.isEmpty, elements.allSatisfy({ !$0.name.isEmpty }) else { throw mismatch([String: Any].self) }
        let names = CHNames(elements.map(\.name))
        return KeyedDecodingContainer(CHFieldsContainer<Key>(base: self, fields: elements, names: names, row: row))
    }

    func unkeyedContainer() throws -> any UnkeyedDecodingContainer {
        guard let (column, row) = column.resolved(row) else { throw notFound([Any].self) }
        if let (nested, range) = column.arrayElements(at: row) {
            return CHElementsContainer(codingPath: codingPath, count: range.count) { (nested, range.lowerBound + $0) }
        }
        // Swift decodes dictionaries whose keys are neither String nor Int from alternating keys and values.
        if let (keys, values, range) = column.mapEntries(at: row) {
            guard try keys.slice(range).hasDistinctValues() else {
                throw DecodingError.dataCorrupted(.init(codingPath: codingPath, debugDescription: "A key repeats in a map"))
            }
            return CHElementsContainer(codingPath: codingPath, count: range.count * 2) {
                ($0.isMultiple(of: 2) ? keys : values, range.lowerBound + $0 / 2)
            }
        }
        let elements = column.elements
        guard !elements.isEmpty else { throw mismatch([Any].self) }
        return CHElementsContainer(codingPath: codingPath, count: elements.count) { (elements[$0], row) }
    }

    func singleValueContainer() throws -> any SingleValueDecodingContainer {
        CHSingleContainer(column: column, row: row, codingPath: codingPath)
    }

    private func mismatch(_ type: Any.Type) -> DecodingError {
        .typeMismatch(type, .init(codingPath: codingPath, debugDescription: "Column type is \(column.type)"))
    }

    private func notFound(_ type: Any.Type) -> DecodingError {
        .valueNotFound(type, .init(codingPath: codingPath, debugDescription: "The value is NULL"))
    }
}

extension CHColumn {
    fileprivate func hasDistinctValues() throws -> Bool {
        let plain = try converted(to: type.unwrapped).storage
        guard case .dictionary(_, let keys, _) = try plain.dictionaryEncoded() else { return true }
        return keys.count == count
    }

    /// The text of a Map key for types that Swift dictionaries decode by name.
    fileprivate func keyName(at row: Int) -> String? {
        guard let (column, row) = resolved(row) else { return nil }
        if column.type.isInteger { return column.naturalValue(at: row).map { "\($0)" } }
        return try? String.value(in: column, at: row)
    }
}

/// Fields of a row or of a named Tuple.
private struct CHFieldsContainer<Key: CodingKey>: KeyedDecodingContainerProtocol {
    let base: any Decoder
    let fields: [CHColumn]
    let names: CHNames
    let row: Int

    var codingPath: [any CodingKey] { base.codingPath }
    var allKeys: [Key] { names.names.compactMap { Key(stringValue: $0) } }

    func contains(_ key: Key) -> Bool {
        names.index(of: key.stringValue) != nil
    }

    @inline(__always)
    private func field(_ key: Key) throws -> CHColumn {
        guard let index = names.index(of: key.stringValue) else {
            throw DecodingError.keyNotFound(key, .init(
                codingPath: codingPath,
                debugDescription: "No column named \(key.stringValue); there are \(names.list)"
            ))
        }
        return fields[index]
    }

    func decodeNil(forKey key: Key) throws -> Bool {
        try field(key).isNull(at: row)
    }

    func decode<T: Decodable>(_ type: T.Type, forKey key: Key) throws -> T {
        try decodeElement(try field(key), row, as: type, at: codingPath + [key])
    }

    // The default implementations of `decodeIfPresent` look the column up three times.
    private func decodeOptional<T: Decodable>(_ type: T.Type, _ key: Key) throws -> T? {
        guard let index = names.index(of: key.stringValue), !fields[index].isNull(at: row) else { return nil }
        return try decodeElement(fields[index], row, as: type, at: codingPath + [key])
    }

    func decodeIfPresent<T: Decodable>(_ type: T.Type, forKey key: Key) throws -> T? { try decodeOptional(type, key) }
    func decodeIfPresent(_ type: Bool.Type, forKey key: Key) throws -> Bool? { try decodeOptional(type, key) }
    func decodeIfPresent(_ type: String.Type, forKey key: Key) throws -> String? { try decodeOptional(type, key) }
    func decodeIfPresent(_ type: Double.Type, forKey key: Key) throws -> Double? { try decodeOptional(type, key) }
    func decodeIfPresent(_ type: Float.Type, forKey key: Key) throws -> Float? { try decodeOptional(type, key) }
    func decodeIfPresent(_ type: Int.Type, forKey key: Key) throws -> Int? { try decodeOptional(type, key) }
    func decodeIfPresent(_ type: Int8.Type, forKey key: Key) throws -> Int8? { try decodeOptional(type, key) }
    func decodeIfPresent(_ type: Int16.Type, forKey key: Key) throws -> Int16? { try decodeOptional(type, key) }
    func decodeIfPresent(_ type: Int32.Type, forKey key: Key) throws -> Int32? { try decodeOptional(type, key) }
    func decodeIfPresent(_ type: Int64.Type, forKey key: Key) throws -> Int64? { try decodeOptional(type, key) }
    func decodeIfPresent(_ type: UInt.Type, forKey key: Key) throws -> UInt? { try decodeOptional(type, key) }
    func decodeIfPresent(_ type: UInt8.Type, forKey key: Key) throws -> UInt8? { try decodeOptional(type, key) }
    func decodeIfPresent(_ type: UInt16.Type, forKey key: Key) throws -> UInt16? { try decodeOptional(type, key) }
    func decodeIfPresent(_ type: UInt32.Type, forKey key: Key) throws -> UInt32? { try decodeOptional(type, key) }
    func decodeIfPresent(_ type: UInt64.Type, forKey key: Key) throws -> UInt64? { try decodeOptional(type, key) }

    // Codable has separate methods for these two, and their default implementations always throw.
    func decode(_ type: Int128.Type, forKey key: Key) throws -> Int128 { try decodeElement(try field(key), row, as: type, at: codingPath + [key]) }
    func decode(_ type: UInt128.Type, forKey key: Key) throws -> UInt128 { try decodeElement(try field(key), row, as: type, at: codingPath + [key]) }
    func decodeIfPresent(_ type: Int128.Type, forKey key: Key) throws -> Int128? { try decodeOptional(type, key) }
    func decodeIfPresent(_ type: UInt128.Type, forKey key: Key) throws -> UInt128? { try decodeOptional(type, key) }

    func nestedContainer<NestedKey: CodingKey>(keyedBy type: NestedKey.Type, forKey key: Key) throws -> KeyedDecodingContainer<NestedKey> {
        try superDecoder(forKey: key).container(keyedBy: type)
    }

    func nestedUnkeyedContainer(forKey key: Key) throws -> any UnkeyedDecodingContainer {
        try superDecoder(forKey: key).unkeyedContainer()
    }

    func superDecoder() throws -> any Decoder { base }

    func superDecoder(forKey key: Key) throws -> any Decoder {
        CHElementDecoder(column: try field(key), row: row, codingPath: codingPath + [key])
    }
}

private struct CHMapContainer<Key: CodingKey>: KeyedDecodingContainerProtocol {
    let base: any Decoder
    let values: CHColumn
    let rows: [String: Int]

    var codingPath: [any CodingKey] { base.codingPath }
    var allKeys: [Key] { rows.keys.compactMap { Key(stringValue: $0) } }

    func contains(_ key: Key) -> Bool { rows[key.stringValue] != nil }

    private func row(_ key: Key) throws -> Int {
        guard let row = rows[key.stringValue] else {
            throw DecodingError.keyNotFound(key, .init(codingPath: codingPath, debugDescription: "No key \(key.stringValue) in the map"))
        }
        return row
    }

    func decodeNil(forKey key: Key) throws -> Bool {
        values.isNull(at: try row(key))
    }

    func decode<T: Decodable>(_ type: T.Type, forKey key: Key) throws -> T {
        try decodeElement(values, try row(key), as: type, at: codingPath + [key])
    }

    func decode(_ type: Int128.Type, forKey key: Key) throws -> Int128 { try decodeElement(values, try row(key), as: type, at: codingPath + [key]) }
    func decode(_ type: UInt128.Type, forKey key: Key) throws -> UInt128 { try decodeElement(values, try row(key), as: type, at: codingPath + [key]) }

    func nestedContainer<NestedKey: CodingKey>(keyedBy type: NestedKey.Type, forKey key: Key) throws -> KeyedDecodingContainer<NestedKey> {
        try superDecoder(forKey: key).container(keyedBy: type)
    }

    func nestedUnkeyedContainer(forKey key: Key) throws -> any UnkeyedDecodingContainer {
        try superDecoder(forKey: key).unkeyedContainer()
    }

    func superDecoder() throws -> any Decoder { base }

    func superDecoder(forKey key: Key) throws -> any Decoder {
        CHElementDecoder(column: values, row: try row(key), codingPath: codingPath + [key])
    }
}

private struct CHElementsContainer: UnkeyedDecodingContainer {
    let codingPath: [any CodingKey]
    let count: Int?
    let element: (Int) -> (CHColumn, Int)
    private(set) var currentIndex = 0

    init(codingPath: [any CodingKey], count: Int, element: @escaping (Int) -> (CHColumn, Int)) {
        self.codingPath = codingPath
        self.count = count
        self.element = element
    }

    var isAtEnd: Bool { currentIndex >= count! }

    private var elementPath: [any CodingKey] { codingPath + [CHIndexKey(intValue: currentIndex)] }

    private func current(_ type: Any.Type) throws -> (CHColumn, Int) {
        guard !isAtEnd else {
            throw DecodingError.valueNotFound(type, .init(codingPath: elementPath, debugDescription: "No more elements"))
        }
        return element(currentIndex)
    }

    mutating func decodeNil() throws -> Bool {
        let (column, row) = try current(Any?.self)
        // Only advance past NULL; leave other values for the next decode call.
        guard column.isNull(at: row) else { return false }
        currentIndex += 1
        return true
    }

    mutating func decode<T: Decodable>(_ type: T.Type) throws -> T { try next(type) }
    mutating func decode(_ type: Int128.Type) throws -> Int128 { try next(type) }
    mutating func decode(_ type: UInt128.Type) throws -> UInt128 { try next(type) }

    private mutating func next<T: Decodable>(_ type: T.Type) throws -> T {
        let (column, row) = try current(type)
        let result = try decodeElement(column, row, as: type, at: elementPath)
        currentIndex += 1
        return result
    }

    mutating func nestedContainer<NestedKey: CodingKey>(keyedBy type: NestedKey.Type) throws -> KeyedDecodingContainer<NestedKey> {
        try superDecoder().container(keyedBy: type)
    }

    mutating func nestedUnkeyedContainer() throws -> any UnkeyedDecodingContainer {
        try superDecoder().unkeyedContainer()
    }

    mutating func superDecoder() throws -> any Decoder {
        let (column, row) = try current(Any.self)
        let decoder = CHElementDecoder(column: column, row: row, codingPath: elementPath)
        currentIndex += 1
        return decoder
    }
}

private struct CHSingleContainer: SingleValueDecodingContainer {
    let column: CHColumn
    let row: Int
    let codingPath: [any CodingKey]

    func decodeNil() -> Bool { column.isNull(at: row) }

    func decode<T: Decodable>(_ type: T.Type) throws -> T { try decodeElement(column, row, as: type, at: codingPath) }
    func decode(_ type: Int128.Type) throws -> Int128 { try decodeElement(column, row, as: type, at: codingPath) }
    func decode(_ type: UInt128.Type) throws -> UInt128 { try decodeElement(column, row, as: type, at: codingPath) }
}

private struct CHIndexKey: CodingKey {
    let index: Int
    var stringValue: String { "Index \(index)" }
    var intValue: Int? { index }

    init(intValue: Int) { index = intValue }
    init?(stringValue: String) { nil }
}

/// `path` is only built when it is needed: for errors and nested models.
func decodeElement<T: Decodable>(
    _ column: CHColumn,
    _ row: Int,
    as type: T.Type,
    at path: @autoclosure () -> [any CodingKey]
) throws -> T {
    do {
        // Comparing metatypes is much cheaper than the cast to `any CHValue.Type` below.
        if T.self == Int.self { return try column.uncheckedValue(at: row, as: Int.self) as! T }
        if T.self == String.self { return try column.uncheckedValue(at: row, as: String.self) as! T }
        if T.self == UInt64.self { return try column.uncheckedValue(at: row, as: UInt64.self) as! T }
        if T.self == Int64.self { return try column.uncheckedValue(at: row, as: Int64.self) as! T }
        if T.self == Double.self { return try column.uncheckedValue(at: row, as: Double.self) as! T }
        if T.self == Date.self { return try column.uncheckedValue(at: row, as: Date.self) as! T }
        if T.self == Bool.self { return try column.uncheckedValue(at: row, as: Bool.self) as! T }
        if let valueType = T.self as? any CHValue.Type { return try column.anyValue(at: row, as: valueType) as! T }
    } catch let error as CHError {
        let context = DecodingError.Context(codingPath: path(), debugDescription: error.description, underlyingError: error)
        throw column.isNull(at: row) ? DecodingError.valueNotFound(type, context) : DecodingError.typeMismatch(type, context)
    }
    if case .map = column.type.unwrapped, let dictionary = T.self as? any CHModelDictionary.Type,
       let (column, row) = column.resolved(row), let (keys, values, range) = column.mapEntries(at: row) {
        return try dictionary.decode(keys, values, range, at: path()) as! T
    }
    return try T(from: CHElementDecoder(column: column, row: row, codingPath: path()))
}

/// True for types that are read from one column, so that a row of them is its first column.
func isRead(fromOneColumn type: Any.Type) -> Bool {
    type is any CHValue.Type || type is any CHModelDictionary.Type
}

/// Dictionaries of models. Left alone, Swift would silently drop entries whose keys become equal, such as the text keys
/// "1" and "01" of a dictionary by `Int`.
private protocol CHModelDictionary {
    static func decode(_ keys: CHColumn, _ values: CHColumn, _ range: Range<Int>, at path: [any CodingKey]) throws -> Self
}

extension Dictionary: CHModelDictionary where Key: Decodable, Value: Decodable {
    fileprivate static func decode(_ keys: CHColumn, _ values: CHColumn, _ range: Range<Int>, at path: [any CodingKey]) throws -> Self {
        var result: Self = [:]
        result.reserveCapacity(range.count)
        for entry in range {
            let key = try decodeElement(keys, entry, as: Key.self, at: path)
            let value = try decodeElement(values, entry, as: Value.self, at: path + [CHIndexKey(intValue: entry - range.lowerBound)])
            guard result.updateValue(value, forKey: key) == nil else {
                throw DecodingError.dataCorrupted(.init(codingPath: path, debugDescription: "Key \(key) repeats in a map"))
            }
        }
        return result
    }
}

extension CHColumn {
    fileprivate func anyValue<T: CHValue>(at row: Int, as type: T.Type) throws -> any CHValue {
        try uncheckedValue(at: row, as: type)
    }
}
