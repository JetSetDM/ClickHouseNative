import Foundation

/// Collects `Encodable` models column by column. The column types become known only when the server answers the INSERT,
/// so the values are kept in Swift types until then.
final class CHRowCollector {
    private let root = CHSlot()
    private let problems = CHEncodingState()

    func append<T: Encodable>(_ row: T) throws {
        let index = root.count
        try row.encode(to: CHRowEncoder(slot: root, row: index, codingPath: [], problems: problems))
        if let problem = problems.first { throw problem }
        guard root.object != nil, root.count == index + 1 else {
            throw EncodingError.invalidValue(row, .init(codingPath: [], debugDescription: "\(T.self) has no named properties"))
        }
    }

    /// Makes room for the next rows. The properties and their types stay known.
    func removeRows() {
        root.removeRows()
        problems.byteCount = 0
    }

    /// Bytes of the values in memory, without numbers and the like.
    var byteCount: Int { problems.byteCount }

    /// Properties in the order they are encoded.
    var names: [String] { root.object?.names ?? [] }
    var count: Int { root.count }

    /// - Parameter index: The position in `names`.
    func column(at index: Int, type: CHType) throws -> CHColumn {
        let name = names[index]
        do {
            return CHColumn(name: name, type: type, storage: try root.object!.completeField(index).build(type))
        } catch CHError.invalidValue(let reason) {
            throw CHError.invalidValue("Column \(name): \(reason)")
        }
    }
}

private final class CHEncodingState {
    /// Some methods of `Encoder` cannot throw. What goes wrong there is kept here and thrown after the row.
    private(set) var first: (any Error)?
    /// The size of strings and other values without a fixed size.
    var byteCount = 0

    func attempt<T>(_ body: () throws -> T) -> T? {
        do {
            return try body()
        } catch {
            if first == nil { first = error }
            return nil
        }
    }
}

/// Values of one property. What it holds is decided by its first non-nil value.
private final class CHSlot {
    private(set) var count = 0
    private var draft: CHDraft?
    /// Rows without a value; the draft holds only the others.
    private var nulls: [UInt8]?

    var object: CHObjectDraft? { draft as? CHObjectDraft }

    func appendNil() {
        if nulls == nil { nulls = [UInt8](repeating: 0, count: count) }
        nulls!.append(1)
        count += 1
    }

    /// Fills the rows where the property was not encoded.
    func pad(to row: Int) {
        while count < row { appendNil() }
    }

    func append<T: CHValue>(_ value: T, at path: @autoclosure () -> [any CodingKey]) throws {
        if let draft = draft as? CHValueDraft<T> {
            draft.values.append(value)
        } else {
            try expect(value, path()) { CHValueDraft<T>() }.values.append(value)
        }
        advance()
    }

    // The next three return the draft for row `row` of this slot. An encoder may ask for the same container several
    // times, so the row is added only once.

    func object(row: Int, at path: [any CodingKey]) throws -> CHObjectDraft {
        let draft = try expect("an object", path) { CHObjectDraft() }
        if count == row {
            draft.count += 1
            advance()
        }
        return draft
    }

    func list(row: Int, at path: [any CodingKey]) throws -> CHListDraft {
        let draft = try expect("an array", path) { CHListDraft() }
        if count == row {
            draft.starts.append(draft.elements.count)
            advance()
        }
        return draft
    }

    func map(at path: [any CodingKey]) throws -> CHMapDraft {
        let draft = try expect("a dictionary", path) { CHMapDraft() }
        draft.starts.append(draft.keys.count)
        advance()
        return draft
    }

    func removeRows() {
        count = 0
        nulls = nil
        draft?.removeRows()
    }

    private func advance() {
        nulls?.append(0)
        count += 1
    }

    private func expect<D: CHDraft>(_ value: Any, _ path: [any CodingKey], create: () -> D) throws -> D {
        guard let draft else {
            let created = create()
            self.draft = created
            return created
        }
        guard let known = draft as? D else {
            throw EncodingError.invalidValue(value, .init(codingPath: path, debugDescription: "The type differs from the previous rows"))
        }
        return known
    }

    func build(_ type: CHType) throws -> CHStorage {
        switch type {
        case .lowCardinality(let nested):
            return try build(nested).dictionaryEncoded()
        case .nullable(let nested):
            let flags = nulls ?? [UInt8](repeating: 0, count: count)
            let values = try draft?.build(nested) ?? nested.emptyStorage()
            return .nullable(nulls: flags, nulls == nil ? values : values.spread(over: flags, type: nested))
        case .nothing where draft == nil:
            return .nothing(count)
        default:
            if let row = nulls?.firstIndex(of: 1) {
                throw CHError.invalidValue("nil at row \(row), but the column type \(type) is not Nullable")
            }
            return try draft?.build(type) ?? type.emptyStorage()
        }
    }
}

private class CHDraft {
    func build(_ type: CHType) throws -> CHStorage { fatalError("Overridden by every draft") }
    func removeRows() { fatalError("Overridden by every draft") }

    /// Turns the starts of lists into their ends.
    static func ends(_ starts: [Int], total: Int) -> [Int] {
        starts.isEmpty ? [] : starts.dropFirst() + [total]
    }
}

private final class CHValueDraft<T: CHValue>: CHDraft {
    var values: [T] = []

    override func build(_ type: CHType) throws -> CHStorage {
        try T.build(type, values).storage
    }

    override func removeRows() {
        values.removeAll(keepingCapacity: true)
    }
}

/// Models: the root rows or a named Tuple.
private final class CHObjectDraft: CHDraft {
    /// Takes the values that follow a problem; they are never sent.
    static var detached: CHObjectDraft {
        let draft = CHObjectDraft()
        draft.count = 1
        return draft
    }

    var count = 0
    private(set) var names: [String] = []
    private var fields: [CHSlot] = []
    private var positions: [String: Int] = [:]
    /// Models encode their properties in the same order every time, so this guess saves most lookups.
    private var expected = 0

    /// The slot for a property of the current row.
    func field(_ name: String, at path: @autoclosure () -> [any CodingKey]) throws -> CHSlot {
        let index = expected < names.count && names[expected] == name ? expected : positions[name] ?? {
            positions[name] = fields.count
            names.append(name)
            fields.append(CHSlot())
            return fields.count - 1
        }()
        expected = index + 1 == fields.count ? 0 : index + 1
        let slot = fields[index]
        slot.pad(to: count - 1)
        guard slot.count == count - 1 else {
            throw EncodingError.invalidValue(name, .init(codingPath: path(), debugDescription: "\(name) is encoded twice"))
        }
        return slot
    }

    override func removeRows() {
        count = 0
        expected = 0
        for field in fields { field.removeRows() }
    }

    func completeField(_ index: Int) -> CHSlot {
        fields[index].pad(to: count)
        return fields[index]
    }

    override func build(_ type: CHType) throws -> CHStorage {
        guard case .tuple(let elements) = type else {
            throw CHError.invalidValue("A model needs a Tuple with named elements, the column type is \(type)")
        }
        let elementNames = CHNames(elements.map { $0.name ?? "" })
        var sources = [Int?](repeating: nil, count: elements.count)
        for (field, name) in names.enumerated() {
            guard let element = elementNames.index(of: name), sources[element] == nil else {
                throw CHError.invalidValue("The property \(name) has no element of its own in \(type)")
            }
            sources[element] = field
        }
        return .tuple(count: count, try elements.indices.map { index in
            guard let field = sources[index] else {
                throw CHError.invalidValue("The model has no property for element \(elements[index].name ?? "without a name") of \(type)")
            }
            return try completeField(field).build(elements[index].type)
        })
    }
}

/// Arrays whose elements are models, dictionaries or other arrays of them.
private final class CHListDraft: CHDraft {
    let elements = CHSlot()
    var starts: [Int] = []

    override func build(_ type: CHType) throws -> CHStorage {
        guard case .array(let nested) = type else {
            throw CHError.invalidValue("An array needs an Array column, the column type is \(type)")
        }
        return .array(ends: Self.ends(starts, total: elements.count), try elements.build(nested))
    }

    override func removeRows() {
        elements.removeRows()
        starts.removeAll(keepingCapacity: true)
    }
}

/// Dictionaries whose keys or values are models or other types that are only `Encodable`.
private final class CHMapDraft: CHDraft {
    let keys = CHSlot()
    let values = CHSlot()
    var starts: [Int] = []

    override func build(_ type: CHType) throws -> CHStorage {
        guard case .map(let keyType, let valueType) = type else {
            throw CHError.invalidValue("A dictionary needs a Map column, the column type is \(type)")
        }
        return .map(ends: Self.ends(starts, total: keys.count), keys: try keys.build(keyType), values: try values.build(valueType))
    }

    override func removeRows() {
        keys.removeRows()
        values.removeRows()
        starts.removeAll(keepingCapacity: true)
    }
}

/// Values without a fixed size.
private protocol CHLargeValue {
    var byteCount: Int { get }
}

extension String: CHLargeValue { fileprivate var byteCount: Int { utf8.count } }
extension Data: CHLargeValue { fileprivate var byteCount: Int { count } }
extension Array: CHLargeValue {
    fileprivate var byteCount: Int {
        let isFixed = !(Element.self is any CHLargeValue.Type)
        return count * MemoryLayout<Element>.stride + (isFixed ? 0 : reduce(0) { $0 + ($1 as! any CHLargeValue).byteCount })
    }
}
extension Dictionary: CHLargeValue { fileprivate var byteCount: Int { Array(keys).byteCount + Array(values).byteCount } }

/// Gives access to the entries of a dictionary, whose own `encode(to:)` mixes keys and values.
private protocol CHEncodableDictionary {
    func encodeEntries(_ body: (any Encodable, any Encodable) throws -> Void) throws
}

extension Dictionary: CHEncodableDictionary where Key: Encodable, Value: Encodable {
    fileprivate func encodeEntries(_ body: (any Encodable, any Encodable) throws -> Void) throws {
        for (key, value) in self { try body(key, value) }
    }
}

// MARK: - Encoder

private struct CHRowEncoder: Encoder {
    let slot: CHSlot
    let row: Int
    let codingPath: [any CodingKey]
    let problems: CHEncodingState
    var userInfo: [CodingUserInfoKey: Any] { [:] }

    func container<Key: CodingKey>(keyedBy type: Key.Type) -> KeyedEncodingContainer<Key> {
        // The row exists from here on, even if no property follows.
        let object = problems.attempt { try slot.object(row: row, at: codingPath) }
        return KeyedEncodingContainer(CHObjectContainer<Key>(encoder: self, object: object ?? CHObjectDraft.detached))
    }

    func unkeyedContainer() -> any UnkeyedEncodingContainer {
        let list = problems.attempt { try slot.list(row: row, at: codingPath) }
        return CHListContainer(encoder: self, list: list ?? CHListDraft())
    }

    func singleValueContainer() -> any SingleValueEncodingContainer {
        CHSingleValueContainer(encoder: self)
    }
}

private func encodeElement<T: Encodable>(
    _ value: T,
    into slot: CHSlot,
    at path: @autoclosure () -> [any CodingKey],
    _ problems: CHEncodingState
) throws {
    // Comparing metatypes is much cheaper than the cast to `any CHValue` below.
    if T.self == Int.self { return try slot.append(value as! Int, at: path()) }
    if T.self == String.self {
        let text = value as! String
        problems.byteCount += text.utf8.count
        return try slot.append(text, at: path())
    }
    if T.self == UInt64.self { return try slot.append(value as! UInt64, at: path()) }
    if T.self == Double.self { return try slot.append(value as! Double, at: path()) }
    if T.self == Date.self { return try slot.append(value as! Date, at: path()) }
    if let known = T.self as? any CHValue.Type, !known.isOptional, let value = value as? any CHValue {
        problems.byteCount += (value as? any CHLargeValue)?.byteCount ?? 0
        return try slot.append(value, at: path())
    }
    let row = slot.count
    if let dictionary = value as? any CHEncodableDictionary {
        let map = try slot.map(at: path())
        let path = path()
        return try dictionary.encodeEntries { key, value in
            try encodeElement(key, into: map.keys, at: path, problems)
            try encodeElement(value, into: map.values, at: path, problems)
        }
    }
    try value.encode(to: CHRowEncoder(slot: slot, row: row, codingPath: path(), problems: problems))
    guard slot.count == row + 1 else {
        throw EncodingError.invalidValue(value, .init(codingPath: path(), debugDescription: "\(T.self) did not encode exactly one value"))
    }
}

private struct CHObjectContainer<Key: CodingKey>: KeyedEncodingContainerProtocol {
    let encoder: CHRowEncoder
    let object: CHObjectDraft
    var codingPath: [any CodingKey] { encoder.codingPath }

    private func field(_ key: Key) throws -> CHSlot {
        try object.field(key.stringValue, at: codingPath)
    }

    private func put<T: Encodable>(_ value: T?, _ key: Key) throws {
        let slot = try field(key)
        guard let value else { return slot.appendNil() }
        try encodeElement(value, into: slot, at: codingPath + [key], encoder.problems)
    }

    mutating func encodeNil(forKey key: Key) throws { try field(key).appendNil() }
    mutating func encode<T: Encodable>(_ value: T, forKey key: Key) throws { try put(value, key) }

    // The default implementations of `encodeIfPresent` skip nil, and the column would be missing from the INSERT.
    // `KeyedEncodingContainerProtocol` has one for each of these types, so a generic method alone does not replace them.
    mutating func encodeIfPresent<T: Encodable>(_ value: T?, forKey key: Key) throws { try put(value, key) }
    mutating func encodeIfPresent(_ value: Bool?, forKey key: Key) throws { try put(value, key) }
    mutating func encodeIfPresent(_ value: String?, forKey key: Key) throws { try put(value, key) }
    mutating func encodeIfPresent(_ value: Double?, forKey key: Key) throws { try put(value, key) }
    mutating func encodeIfPresent(_ value: Float?, forKey key: Key) throws { try put(value, key) }
    mutating func encodeIfPresent(_ value: Int?, forKey key: Key) throws { try put(value, key) }
    mutating func encodeIfPresent(_ value: Int8?, forKey key: Key) throws { try put(value, key) }
    mutating func encodeIfPresent(_ value: Int16?, forKey key: Key) throws { try put(value, key) }
    mutating func encodeIfPresent(_ value: Int32?, forKey key: Key) throws { try put(value, key) }
    mutating func encodeIfPresent(_ value: Int64?, forKey key: Key) throws { try put(value, key) }
    mutating func encodeIfPresent(_ value: Int128?, forKey key: Key) throws { try put(value, key) }
    mutating func encodeIfPresent(_ value: UInt?, forKey key: Key) throws { try put(value, key) }
    mutating func encodeIfPresent(_ value: UInt8?, forKey key: Key) throws { try put(value, key) }
    mutating func encodeIfPresent(_ value: UInt16?, forKey key: Key) throws { try put(value, key) }
    mutating func encodeIfPresent(_ value: UInt32?, forKey key: Key) throws { try put(value, key) }
    mutating func encodeIfPresent(_ value: UInt64?, forKey key: Key) throws { try put(value, key) }
    mutating func encodeIfPresent(_ value: UInt128?, forKey key: Key) throws { try put(value, key) }

    // For these two the default implementations of `encode` always throw.
    mutating func encode(_ value: Int128, forKey key: Key) throws { try put(value, key) }
    mutating func encode(_ value: UInt128, forKey key: Key) throws { try put(value, key) }

    mutating func nestedContainer<NestedKey: CodingKey>(keyedBy type: NestedKey.Type, forKey key: Key) -> KeyedEncodingContainer<NestedKey> {
        superEncoder(forKey: key).container(keyedBy: type)
    }

    mutating func nestedUnkeyedContainer(forKey key: Key) -> any UnkeyedEncodingContainer {
        superEncoder(forKey: key).unkeyedContainer()
    }

    mutating func superEncoder() -> any Encoder { encoder }

    mutating func superEncoder(forKey key: Key) -> any Encoder {
        let slot = encoder.problems.attempt { try field(key) } ?? CHSlot()
        return CHRowEncoder(slot: slot, row: slot.count, codingPath: codingPath + [key], problems: encoder.problems)
    }
}

private struct CHListContainer: UnkeyedEncodingContainer {
    let encoder: CHRowEncoder
    let list: CHListDraft
    var codingPath: [any CodingKey] { encoder.codingPath }
    var count: Int { list.elements.count - (list.starts.last ?? 0) }

    private func put(_ value: some Encodable) throws {
        try encodeElement(value, into: list.elements, at: codingPath, encoder.problems)
    }

    mutating func encodeNil() throws { list.elements.appendNil() }
    mutating func encode<T: Encodable>(_ value: T) throws { try put(value) }
    mutating func encode(_ value: Int128) throws { try put(value) }
    mutating func encode(_ value: UInt128) throws { try put(value) }

    mutating func nestedContainer<NestedKey: CodingKey>(keyedBy type: NestedKey.Type) -> KeyedEncodingContainer<NestedKey> {
        superEncoder().container(keyedBy: type)
    }

    mutating func nestedUnkeyedContainer() -> any UnkeyedEncodingContainer {
        superEncoder().unkeyedContainer()
    }

    mutating func superEncoder() -> any Encoder {
        CHRowEncoder(slot: list.elements, row: list.elements.count, codingPath: codingPath, problems: encoder.problems)
    }
}

private struct CHSingleValueContainer: SingleValueEncodingContainer {
    let encoder: CHRowEncoder
    var codingPath: [any CodingKey] { encoder.codingPath }

    private func put(_ value: some Encodable) throws {
        try encodeElement(value, into: encoder.slot, at: codingPath, encoder.problems)
    }

    mutating func encodeNil() throws { encoder.slot.appendNil() }
    mutating func encode<T: Encodable>(_ value: T) throws { try put(value) }
    mutating func encode(_ value: Int128) throws { try put(value) }
    mutating func encode(_ value: UInt128) throws { try put(value) }
}
