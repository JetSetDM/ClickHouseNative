import Foundation

/// Values for the placeholders of a query, which look like `{name:Type}`:
///
///     try await client.query(
///         "SELECT * FROM users WHERE id > {id:UInt64} AND name IN {names:Array(String)}",
///         parameters: ["id": 10, "names": ["Ann", "Bob"]],
///         as: User.self
///     )
///
/// The values travel apart from the SQL, so nothing in them can change the query. They follow the same rules as inserted
/// values: whatever fits a column of the type also fits a placeholder. For the name of a table or a column use the type
/// `Identifier` and a `String`.
///
/// Limits of the server: parameters need ClickHouse 22.8 or newer. Before 26.9 they cannot be called like a setting with
/// several words, such as `max_threads`, and `Float64` values far above 1e15 or close to zero can be off in the last digit.
public typealias CHParameters = [String: any CHValue]

/// A parameter as the server expects it: text like in the TabSeparated format.
struct CHEncodedParameter: Sendable, Equatable {
    let name: String
    let text: [UInt8]

    /// The protocol wants the text in quotes, with escapes of its own.
    var quotedText: [UInt8] {
        let mark = UInt8(ascii: "'"), backslash = UInt8(ascii: "\\")
        return [mark] + text.flatMap { $0 == mark || $0 == backslash ? [backslash, $0] : [$0] } + [mark]
    }

    /// Settings with names that suit parameters too. Servers before 26.9 mix them up.
    private static let settingNames: Set<String> = [
        "limit", "offset", "final", "priority", "readonly", "extremes", "dialect", "workload", "compatibility"
    ]

    /// Converts the values to the types that the query names.
    /// - Parameter avoidsSettings: Renames placeholders that are called like a setting.
    /// - Returns: The parameters and the query with the new names.
    static func encode(
        _ parameters: CHParameters, for sql: String, avoidsSettings: Bool
    ) throws -> (sql: String, parameters: [CHEncodedParameter]) {
        guard !parameters.isEmpty else { return (sql, []) }
        let placeholders = CHPlaceholder.all(in: sql)
        let usedNames = Set(placeholders.map(\.name)).union(parameters.keys)
        func newName(_ name: String) -> String {
            guard avoidsSettings, settingNames.contains(name) else { return name }
            var result = name + "_parameter"
            while usedNames.contains(result) { result += "_" }
            return result
        }

        let encoded = try parameters.map { name, value in
            let types = Set(placeholders.filter { isSameName($0.name, name) }.map(\.type))
            let texts = try types.map { try encode(value, name, $0) }
            guard let text = texts.first else {
                throw CHError.invalidValue("The query has no placeholder for the parameter \(name), it would look like {\(name):Type}")
            }
            // The server gets one text for all places.
            guard texts.allSatisfy({ $0 == text }) else {
                throw CHError.invalidValue("The parameter \(name) is written differently for the types \(types.sorted().joined(separator: " and "))")
            }
            return CHEncodedParameter(name: newName(name), text: text)
        }
        var bytes = Array(sql.utf8)
        for placeholder in placeholders.reversed() where parameters[placeholder.name] != nil {
            bytes.replaceSubrange(placeholder.position, with: newName(placeholder.name).utf8)
        }
        return (String(decoding: bytes, as: UTF8.self), encoded)
    }

    private static func encode(_ value: some CHValue, _ name: String, _ type: String) throws -> [UInt8] {
        do {
            if type == "Identifier" {
                guard let identifier = value as? String else { throw CHError.invalidValue("an Identifier must be a String") }
                return Array(identifier.utf8)
            }
            var text = CHParameterText()
            let column = try CHColumn(name, CHType(parsing: type), [value])
            try text.append(column.type, column.storage, 0, isNested: false)
            return text.bytes
        } catch CHError.invalidValue(let reason) {
            throw CHError.invalidValue("Parameter \(name): \(reason)")
        } catch CHError.malformedData(let reason) {
            // The type was written by the caller, not by the server.
            throw CHError.invalidValue("Parameter \(name): \(reason)")
        } catch CHError.unsupported(let reason) {
            throw CHError.unsupported("Parameter \(name): \(reason)")
        }
    }
}

/// `{name:Type}` in a query.
struct CHPlaceholder: Equatable {
    let name: String
    let type: String
    /// Where the name is in the UTF-8 text of the query.
    let position: Range<Int>

    /// Finds the placeholders outside of strings, quoted names and comments.
    static func all(in sql: String) -> [CHPlaceholder] {
        var scanner = CHPlaceholderScanner(text: Array(sql.utf8))
        var result: [CHPlaceholder] = []
        while let next = scanner.next() { result.append(next) }
        return result
    }
}

/// Follows the lexer of ClickHouse as far as it is needed to find placeholders.
struct CHPlaceholderScanner {
    let text: [UInt8]
    var position = 0

    /// The start of a statement that changes the session, such as `SET`, or nil for all others.
    static func sessionStatement(in sql: String) -> String? {
        // Longer comments in front of a statement are too rare to read all of a large query for them.
        var scanner = CHPlaceholderScanner(text: Array(sql.utf8.prefix(2_000)))
        let words = (0..<4).map { _ in scanner.nextWord() }
        switch words[0] {
        // `SET DEFAULT ROLE` changes a user and not the session.
        case "SET" where words[1] != "DEFAULT", "USE", "BEGIN": return words[0]
        case "START" where words[1] == "TRANSACTION": return "START TRANSACTION"
        case "CREATE" where words[1] == "TEMPORARY" || words[1...] == ["OR", "REPLACE", "TEMPORARY"]: return "CREATE TEMPORARY TABLE"
        default: return nil
        }
    }

    /// The next word in capital letters, or an empty string if something else follows.
    private mutating func nextWord() -> String {
        while position < text.count, !Self.isWord(text[position]) {
            if has("--") || has("# ") || has("#!") {
                skip(past: [UInt8(ascii: "\n")])
            } else if has("/*") {
                position += 2
                skip(past: Array("*/".utf8))
            } else if [0x20, 0x09, 0x0A, 0x0D].contains(text[position]) {
                position += 1
            } else {
                return ""
            }
        }
        let start = position
        while position < text.count, Self.isWord(text[position]) { position += 1 }
        return String(decoding: text[start..<position], as: UTF8.self).uppercased()
    }

    mutating func next() -> CHPlaceholder? {
        while position < text.count {
            switch text[position] {
            case UInt8(ascii: "'"), UInt8(ascii: "\""), UInt8(ascii: "`"):
                skipQuoted()
            case UInt8(ascii: "-") where has("--"), UInt8(ascii: "#") where has("# ") || has("#!"):
                skip(past: [UInt8(ascii: "\n")])
            case UInt8(ascii: "/") where has("/*"):
                position += 2
                skip(past: Array("*/".utf8))
            case UInt8(ascii: "$"):
                skipHeredoc()
            case UInt8(ascii: "{"):
                if let placeholder = readBraces() { return placeholder }
            case let byte where Self.isWord(byte):
                // As a whole, because a name may contain a dollar sign.
                while position < text.count, Self.isWord(text[position]) || text[position] == UInt8(ascii: "$") { position += 1 }
            default:
                position += 1
            }
        }
        return nil
    }

    private static func isWord(_ byte: UInt8) -> Bool {
        byte == UInt8(ascii: "_") || (UInt8(ascii: "0")...UInt8(ascii: "9")).contains(byte)
            || (UInt8(ascii: "a")...UInt8(ascii: "z")).contains(byte | 0x20)
    }

    private func has(_ prefix: String) -> Bool {
        text[position...].starts(with: prefix.utf8)
    }

    private mutating func skip(past end: [UInt8]) {
        while position < text.count, !text[position...].starts(with: end) { position += 1 }
        position = min(position + end.count, text.count)
    }

    /// Moves behind the string or name that starts here.
    private mutating func skipQuoted() {
        let mark = text[position]
        position += 1
        while position < text.count, text[position] != mark {
            position += text[position] == UInt8(ascii: "\\") ? 2 : 1
        }
        position = min(position + 1, text.count)
    }

    /// A string like `$$text$$` or `$tag$text$tag$`.
    private mutating func skipHeredoc() {
        let start = position
        position += 1
        while position < text.count, Self.isWord(text[position]) { position += 1 }
        guard position < text.count, text[position] == UInt8(ascii: "$") else { return }
        position += 1
        skip(past: Array(text[start..<position]))
    }

    /// Returns nil if the braces hold something else, such as a map.
    private mutating func readBraces() -> CHPlaceholder? {
        let isSpace = { (byte: UInt8) in [0x20, 0x09, 0x0A, 0x0D].contains(byte) }
        position += 1
        while position < text.count, isSpace(text[position]) { position += 1 }
        let start = position
        while position < text.count, Self.isWord(text[position]) { position += 1 }
        let name = start..<position
        while position < text.count, isSpace(text[position]) { position += 1 }
        guard !name.isEmpty, position < text.count, text[position] == UInt8(ascii: ":") else { return nil }
        position += 1
        let typeStart = position
        while position < text.count, text[position] != UInt8(ascii: "}") {
            // The labels of an Enum may contain braces.
            if text[position] == UInt8(ascii: "'") { skipQuoted() } else { position += 1 }
        }
        guard position < text.count else { return nil }
        let type = String(decoding: text[typeStart..<position], as: UTF8.self)
        position += 1
        return CHPlaceholder(
            name: String(decoding: text[name], as: UTF8.self), type: type.trimmingCharacters(in: .whitespacesAndNewlines), position: name
        )
    }
}

/// Writes values as text. Inside of arrays, maps and tuples strings are quoted, outside they are only escaped.
private struct CHParameterText {
    private(set) var bytes: [UInt8] = []

    mutating func append(_ type: CHType, _ storage: CHStorage, _ row: Int, isNested: Bool) throws {
        switch (type, storage) {
        case (.nothing, _):
            append(isNested ? "NULL" : "\\N")
        case (.nullable(let inner), .nullable(let nulls, let values)):
            guard nulls[row] == 0 else { return append(isNested ? "NULL" : "\\N") }
            try append(inner, values, row, isNested: isNested)
        case (.lowCardinality(let inner), .dictionary(let indexes, let keys, let isNullable)):
            guard !isNullable || indexes[row] != 0 else { return append(isNested ? "NULL" : "\\N") }
            try append(inner.unwrapped, keys, Int(indexes[row]), isNested: isNested)
        case (.array(let inner), .array(let ends, let values)):
            try appendList(CHColumn.range(ends, row), "[", "]") { text, index in
                try text.append(inner, values, index, isNested: true)
            }
        case (.map(let keyType, let valueType), .map(let ends, let keys, let values)):
            try appendList(CHColumn.range(ends, row), "{", "}") { text, index in
                try text.append(keyType, keys, index, isNested: true)
                text.append(":")
                try text.append(valueType, values, index, isNested: true)
            }
        case (.tuple(let types), .tuple(_, let elements)):
            try appendList(types.indices, "(", ")") { text, index in
                try text.append(types[index].type, elements[index], row, isNested: true)
            }
        case (.string, .strings(let values)), (.json, .strings(let values)):
            appendEscaped(values.bytes[values.range(row)], isNested: isNested)
        case (.fixedString, .fixed(let values)):
            appendEscaped(values.bytes[values.range(row)], isNested: isNested)
        case (.bool, .uint8(let values)):
            append(values[row] == 0 ? "false" : "true")
        case (.date, .uint16(let values)):
            appendQuoted(Self.date(days: Int(values[row])), isNested)
        case (.date32, .int32(let values)):
            appendQuoted(Self.date(days: Int(values[row])), isNested)
        // Seconds since 1970 have no time zone that could be mixed up. With fewer digits they would look like a year.
        case (.dateTime, .uint32(let values)):
            appendQuoted(Self.padded(Int64(values[row]), 10), isNested)
        case (.dateTime64(let scale, _), .int64(let values)):
            appendQuoted(try Self.time(ticks: values[row], scale: scale, type), isNested)
        default:
            // Text of Enum, UUID, addresses and decimals, and numbers.
            let column = CHColumn(name: "", type: type, storage: storage)
            switch type {
            case .enum8, .enum16, .uuid, .ipv4, .ipv6:
                appendEscaped(try column.uncheckedValue(at: row, as: String.self).utf8, isNested: isNested)
            case .decimal: append(try column.uncheckedValue(at: row, as: String.self))
            case .float32: append("\(try column.uncheckedValue(at: row, as: Float.self))")
            case .float64: append("\(try column.uncheckedValue(at: row, as: Double.self))")
            case .int256: append("\(try column.uncheckedValue(at: row, as: CHInt256.self))")
            case .uint256, .uint128: append("\(try column.uncheckedValue(at: row, as: CHUInt256.self))")
            default: append("\(try column.uncheckedValue(at: row, as: Int128.self))")
            }
        }
    }

    private mutating func append(_ text: String) {
        bytes.append(contentsOf: text.utf8)
    }

    private mutating func appendQuoted(_ text: String, _ isNested: Bool) {
        append(isNested ? "'\(text)'" : text)
    }

    private mutating func appendList(
        _ indexes: Range<Int>, _ open: String, _ close: String, _ item: (inout CHParameterText, Int) throws -> Void
    ) rethrows {
        append(open)
        for index in indexes {
            if index > indexes.lowerBound { append(",") }
            try item(&self, index)
        }
        append(close)
    }

    /// Works on bytes, because a String column can hold any.
    private mutating func appendEscaped(_ text: some Sequence<UInt8>, isNested: Bool) {
        if isNested { append("'") }
        for byte in text {
            switch byte {
            case UInt8(ascii: "\\"): append("\\\\")
            case UInt8(ascii: "'"): append("\\'")
            case UInt8(ascii: "\n"): append("\\n")
            case UInt8(ascii: "\t"): append("\\t")
            case UInt8(ascii: "\r"): append("\\r")
            case 0: append("\\0")
            default: bytes.append(byte)
            }
        }
        if isNested { append("'") }
    }

    private static func padded(_ number: Int64, _ length: Int) -> String {
        let digits = String(number)
        return String(repeating: "0", count: max(0, length - digits.count)) + digits
    }

    private static func time(ticks: Int64, scale: Int, _ type: CHType) throws -> String {
        let unit = (0..<scale).reduce(UInt64(1)) { result, _ in result * 10 }
        let (seconds, fraction) = ticks.magnitude.quotientAndRemainder(dividingBy: unit)
        guard seconds < 10_000_000_000 else {
            throw CHError.invalidValue("only times between 1653 and 2286 can be parameters of type \(type)")
        }
        // The server reads -0.5 as 0.5.
        guard ticks >= 0 || seconds > 0 else {
            throw CHError.invalidValue("a time in the last second before 1970 cannot be a parameter of type \(type)")
        }
        return (ticks < 0 ? "-" : "") + padded(Int64(seconds), 10) + (scale == 0 ? "" : "." + padded(Int64(fraction), scale))
    }

    /// `2024-02-29`. The calendar is counted in cycles of 400 years, starting on a 1 March so that leap days come last.
    private static func date(days: Int) -> String {
        let shifted = days + 719_468
        let cycle = (shifted >= 0 ? shifted : shifted - 146_096) / 146_097
        let dayOfCycle = shifted - cycle * 146_097
        let yearOfCycle = (dayOfCycle - dayOfCycle / 1_460 + dayOfCycle / 36_524 - dayOfCycle / 146_096) / 365
        let dayOfYear = dayOfCycle - (365 * yearOfCycle + yearOfCycle / 4 - yearOfCycle / 100)
        let shiftedMonth = (5 * dayOfYear + 2) / 153
        let day = dayOfYear - (153 * shiftedMonth + 2) / 5 + 1
        let month = shiftedMonth < 10 ? shiftedMonth + 3 : shiftedMonth - 9
        let year = yearOfCycle + cycle * 400 + (month <= 2 ? 1 : 0)
        return "\(padded(Int64(year), 4))-\(padded(Int64(month), 2))-\(padded(Int64(day), 2))"
    }
}
