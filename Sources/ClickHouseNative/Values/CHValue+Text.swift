import Foundation

extension String: CHValue {
    /// Besides text columns, a `String` reads the types with an unambiguous text form: Enum, UUID, IPv4, IPv6 and Decimal.
    /// Zero bytes that pad a FixedString are removed.
    public static func value(in column: CHColumn, at row: Int) throws -> String {
        switch (column.type, column.storage) {
        case (.string, .strings(let v)), (.json, .strings(let v)):
            guard let text = v.string(row) else { throw column.notText }
            return text
        case (.fixedString, .fixed(let v)):
            let bytes = v.bytes[v.range(row)]
            let length = (bytes.lastIndex { $0 != 0 } ?? bytes.startIndex - 1) + 1 - bytes.startIndex
            guard let text = String(validating: bytes.prefix(length), as: UTF8.self) else { throw column.notText }
            return text
        case (.enum8(let cases), .int8(let v)):
            return try label(of: Int16(v[row]), in: cases, column)
        case (.enum16(let cases), .int16(let v)):
            return try label(of: v[row], in: cases, column)
        case (.uuid, _): return try column.uncheckedValue(at: row, as: UUID.self).uuidString
        case (.ipv4, .uint32(let v)): return [24, 16, 8, 0].map { String(v[row] >> UInt32($0) & 0xFF) }.joined(separator: ".")
        case (.ipv6, .fixed(let v)): return CHIPAddress.text(v6: v.bytes[v.range(row)])
        case (.decimal, _): return try column.uncheckedValue(at: row, as: CHDecimal.self).description
        default: throw column.mismatch(Self.self)
        }
    }

    private static func label(of value: Int16, in cases: [CHType.EnumCase], _ column: CHColumn) throws -> String {
        guard let match = cases.first(where: { $0.value == value }) else {
            throw CHError.malformedData("Column \(column.name) has no Enum label for \(value)")
        }
        return match.name
    }

    public static func column(of type: CHType, _ values: [String]) throws -> CHColumn {
        func parse<T>(_ parser: (String) -> T?) throws -> [T] {
            try values.enumerated().map { row, text in
                guard let value = parser(text) else { throw cannotStore("\"\(text)\"", type, at: row) }
                return value
            }
        }
        switch type {
        case .string, .json:
            var strings = CHStrings()
            strings.ends.reserveCapacity(values.count)
            strings.bytes.reserveCapacity(values.reduce(0) { $0 + $1.utf8.count })
            for value in values { strings.append(value) }
            return CHColumn(type: type, storage: .strings(strings))
        case .fixedString:
            return try Data.column(of: type, values.map { Data($0.utf8) })
        case .enum8(let cases), .enum16(let cases):
            // By bytes: for Swift two spellings of an accented letter are equal, for ClickHouse they are not.
            let numbers = Dictionary(cases.map { (Array($0.name.utf8), $0.value) }) { first, _ in first }
            let found = try parse { numbers[Array($0.utf8)] }
            if case .enum8 = type { return CHColumn(type: type, storage: .int8(found.map { Int8($0) })) }
            return CHColumn(type: type, storage: .int16(found))
        case .uuid: return try UUID.column(of: type, try parse { UUID(uuidString: $0) })
        case .ipv4: return CHColumn(type: type, storage: .uint32(try parse(CHIPAddress.v4)))
        case .ipv6:
            return CHColumn(type: type, storage: .fixed(CHFixedBytes(bytes: try parse(CHIPAddress.v6).flatMap { $0 }, length: 16)))
        case .decimal: return try CHDecimal.column(of: type, try parse { CHDecimal($0) })
        default: throw cannotStore(type)
        }
    }
}

extension CHColumn {
    var notText: CHError {
        .invalidValue("Column \(name) contains bytes that are not valid UTF-8; read it as Data")
    }
}

/// Raw bytes of String, FixedString and IPv6 columns.
extension Data: CHValue {
    public static func value(in column: CHColumn, at row: Int) throws -> Data {
        switch column.storage {
        case .strings(let v): return Data(v.bytes[v.range(row)])
        case .fixed(let v) where column.type != .uuid: return Data(v.bytes[v.range(row)])
        default: throw column.mismatch(Self.self)
        }
    }

    public static func column(of type: CHType, _ values: [Data]) throws -> CHColumn {
        switch type {
        case .string:
            var strings = CHStrings()
            for value in values { strings.append(value) }
            return CHColumn(type: type, storage: .strings(strings))
        case .fixedString(let length):
            var bytes: [UInt8] = []
            bytes.reserveCapacity(values.count * length)
            for (row, value) in values.enumerated() {
                guard value.count <= length else {
                    throw CHError.invalidValue("Value at row \(row) has \(value.count) bytes, the column type is \(type)")
                }
                bytes.append(contentsOf: value)
                bytes.append(contentsOf: repeatElement(0, count: length - value.count))
            }
            return CHColumn(type: type, storage: .fixed(CHFixedBytes(bytes: bytes, length: length)))
        case .ipv6:
            if let row = values.firstIndex(where: { $0.count != 16 }) { throw cannotStore(values[row], type, at: row) }
            return CHColumn(type: type, storage: .fixed(CHFixedBytes(bytes: values.flatMap { [UInt8]($0) }, length: 16)))
        default: throw cannotStore(type)
        }
    }
}

extension UUID: CHValue {
    public static func value(in column: CHColumn, at row: Int) throws -> UUID {
        guard column.type == .uuid, case .fixed(let v) = column.storage else { throw column.mismatch(Self.self) }
        return v.bytes.withUnsafeBytes { UUID(uuid: $0.loadUnaligned(fromByteOffset: row * 16, as: uuid_t.self)) }
    }

    public static func column(of type: CHType, _ values: [UUID]) throws -> CHColumn {
        guard type == .uuid else { throw cannotStore(type) }
        var bytes: [UInt8] = []
        bytes.reserveCapacity(values.count * 16)
        for value in values { withUnsafeBytes(of: value.uuid) { bytes.append(contentsOf: $0) } }
        return CHColumn(type: type, storage: .fixed(CHFixedBytes(bytes: bytes, length: 16)))
    }
}

enum CHIPAddress {
    static func v4(_ text: String) -> UInt32? {
        // The C function stops at a zero byte and would ignore the rest.
        guard !text.utf8.contains(0) else { return nil }
        var address = in_addr()
        guard inet_pton(AF_INET, text, &address) == 1 else { return nil }
        return UInt32(bigEndian: address.s_addr)
    }

    static func v6(_ text: String) -> [UInt8]? {
        guard !text.utf8.contains(0) else { return nil }
        var address = in6_addr()
        guard inet_pton(AF_INET6, text, &address) == 1 else { return nil }
        return withUnsafeBytes(of: &address) { Array($0) }
    }

    static func text(v6 bytes: ArraySlice<UInt8>) -> String {
        var buffer = [CChar](repeating: 0, count: Int(INET6_ADDRSTRLEN))
        _ = Array(bytes).withUnsafeBytes { inet_ntop(AF_INET6, $0.baseAddress!, &buffer, socklen_t(INET6_ADDRSTRLEN)) }
        return String(decoding: buffer.prefix { $0 != 0 }.map { UInt8(bitPattern: $0) }, as: UTF8.self)
    }
}
