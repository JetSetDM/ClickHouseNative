/// A ClickHouse column type.
public indirect enum CHType: Hashable, Sendable {
    case bool
    case int8, int16, int32, int64, int128, int256
    case uint8, uint16, uint32, uint64, uint128, uint256
    case float32, float64
    case decimal(precision: Int, scale: Int)
    case string
    case fixedString(Int)
    case uuid, ipv4, ipv6
    case date, date32
    case dateTime(timeZone: String?)
    case dateTime64(scale: Int, timeZone: String?)
    case enum8([EnumCase])
    case enum16([EnumCase])
    /// `parameters` is everything between the parentheses, for example `a UInt32, SKIP b`.
    case json(parameters: String?)
    /// The type of a bare `NULL`.
    case nothing
    case nullable(CHType)
    case lowCardinality(CHType)
    case array(CHType)
    case tuple([TupleElement])
    case map(key: CHType, value: CHType)

    public struct EnumCase: Hashable, Sendable {
        public let name: String
        public let value: Int16

        public init(_ name: String, _ value: Int16) {
            self.name = name
            self.value = value
        }
    }

    public struct TupleElement: Hashable, Sendable {
        /// nil for `Tuple(UInt8, String)`, "id" for `Tuple(id UInt8)`.
        public let name: String?
        public let type: CHType

        public init(name: String? = nil, _ type: CHType) {
            self.name = name
            self.type = type
        }
    }
}

extension CHType: CustomStringConvertible {
    /// The name as ClickHouse writes it, for example `Array(Nullable(String))`.
    public var description: String {
        switch self {
        case .bool: return "Bool"
        case .int8: return "Int8"
        case .int16: return "Int16"
        case .int32: return "Int32"
        case .int64: return "Int64"
        case .int128: return "Int128"
        case .int256: return "Int256"
        case .uint8: return "UInt8"
        case .uint16: return "UInt16"
        case .uint32: return "UInt32"
        case .uint64: return "UInt64"
        case .uint128: return "UInt128"
        case .uint256: return "UInt256"
        case .float32: return "Float32"
        case .float64: return "Float64"
        case .decimal(let precision, let scale): return "Decimal(\(precision), \(scale))"
        case .string: return "String"
        case .fixedString(let length): return "FixedString(\(length))"
        case .uuid: return "UUID"
        case .ipv4: return "IPv4"
        case .ipv6: return "IPv6"
        case .date: return "Date"
        case .date32: return "Date32"
        case .dateTime(let timeZone): return "DateTime" + (timeZone.map { "(\(quote($0, with: "'")))" } ?? "")
        case .dateTime64(let scale, let timeZone): return "DateTime64(\(scale)" + (timeZone.map { ", \(quote($0, with: "'"))" } ?? "") + ")"
        case .enum8(let cases): return "Enum8(\(Self.list(cases)))"
        case .enum16(let cases): return "Enum16(\(Self.list(cases)))"
        case .json(let parameters): return "JSON" + (parameters.map { "(\($0))" } ?? "")
        case .nothing: return "Nothing"
        case .nullable(let type): return "Nullable(\(type))"
        case .lowCardinality(let type): return "LowCardinality(\(type))"
        case .array(let type): return "Array(\(type))"
        case .tuple(let elements):
            let list = elements.map { element in
                (element.name.map { quoteIdentifierIfNeeded($0) + " " } ?? "") + element.type.description
            }
            return "Tuple(\(list.joined(separator: ", ")))"
        case .map(let key, let value): return "Map(\(key), \(value))"
        }
    }

    private static func list(_ cases: [EnumCase]) -> String {
        cases.map { "\(quote($0.name, with: "'")) = \($0.value)" }.joined(separator: ", ")
    }

    /// The type without `Nullable` and `LowCardinality`.
    var unwrapped: CHType {
        switch self {
        case .nullable(let type), .lowCardinality(let type): return type.unwrapped
        default: return self
        }
    }
}

private let escapes: [Unicode.Scalar: Unicode.Scalar] = [
    "n": "\n", "t": "\t", "r": "\r", "0": "\0", "b": "\u{8}", "f": "\u{c}"
]

/// Quotes a string literal (`'`) or an identifier (`` ` ``) the way ClickHouse does.
///
/// Works on scalars, not characters: ClickHouse sees a quote even if Swift has merged it with a combining accent.
func quote(_ text: String, with mark: Unicode.Scalar) -> String {
    var result = String.UnicodeScalarView([mark])
    for scalar in text.unicodeScalars {
        if let escape = escapes.first(where: { $0.value == scalar }) {
            result.append("\\")
            result.append(escape.key)
        } else {
            if scalar == mark || scalar == "\\" { result.append("\\") }
            result.append(scalar)
        }
    }
    result.append(mark)
    return String(result)
}

private func quoteIdentifierIfNeeded(_ name: String) -> String {
    let isPlain = name.unicodeScalars.first.map { !("0"..."9").contains($0) } == true
        && name.unicodeScalars.allSatisfy { $0 == "_" || ($0.isASCII && $0.properties.isAlphabetic) || ("0"..."9").contains($0) }
    return isPlain ? name : quote(name, with: "`")
}

/// Compares names like ClickHouse does, byte by byte. Swift would also accept different spellings of an accented letter.
func isSameName(_ left: String, _ right: String) -> Bool {
    // Swift's own comparison is very fast for short names and rules out almost all of them.
    left == right && left.utf8.elementsEqual(right.utf8)
}

extension CHType {
    /// Checks the parameters. The parser guarantees them for types from the server, but a type can also be made by hand.
    func validate() throws(CHError) {
        func check(_ condition: Bool, _ reason: String) throws(CHError) {
            guard condition else { throw .invalidValue("Type \(self) is not valid: \(reason)") }
        }
        switch self {
        case .fixedString(let length):
            try check((1...Int(Int32.max)).contains(length), "the length must be positive")
        case .decimal(let precision, let scale):
            try check((1...76).contains(precision), "the precision must be between 1 and 76")
            try check((0...precision).contains(scale), "the scale must be between 0 and the precision")
        case .dateTime64(let scale, _):
            try check((0...9).contains(scale), "the scale must be between 0 and 9")
        case .enum8(let cases), .enum16(let cases):
            try check(!cases.isEmpty, "there are no values")
            if case .enum8 = self { try check(cases.allSatisfy { Int8(exactly: $0.value) != nil }, "a value does not fit Int8") }
        case .nullable(let type):
            switch type {
            case .nullable, .lowCardinality, .array, .map: try check(false, "\(type) cannot be Nullable")
            default: try type.validate()
            }
        case .lowCardinality(let type):
            var key = type
            if case .nullable(let nested) = type { key = nested }
            switch key {
            case .nullable, .lowCardinality, .array, .map, .tuple, .json, .nothing: try check(false, "\(key) cannot be LowCardinality")
            default: try type.validate()
            }
        case .array(let type):
            try type.validate()
        case .map(let key, let value):
            try key.validate()
            try value.validate()
        case .tuple(let elements):
            for element in elements { try element.type.validate() }
        default:
            break
        }
    }
}

extension CHType {
    /// Parses a type name such as `Map(String, Array(UInt8))`.
    public init(parsing name: String) throws(CHError) {
        var parser = CHTypeParser(name)
        do {
            self = try parser.parseType()
            try parser.expectEnd()
            try validate()
        } catch let error as CHError {
            throw error
        } catch {
            throw .malformedData("Cannot parse type \(name): \(error)")
        }
    }
}

private struct CHTypeParser {
    private let source: String
    private var rest: Substring
    private var depth = 0

    init(_ source: String) {
        self.source = source
        rest = source[...]
    }

    private func error(_ reason: String) -> CHError {
        .malformedData("Cannot parse type \(source): \(reason)")
    }

    mutating func parseType() throws -> CHType {
        // A type name comes from the server; without a limit it could overflow the stack, which is small on
        // the threads of the event loop.
        depth += 1
        defer { depth -= 1 }
        guard depth <= 32 else { throw error("too many nested types") }

        let word = try identifier()
        let name = Self.aliases[word.uppercased()] ?? word
        switch name {
        case "Bool": return .bool
        case "Int8": return .int8
        case "Int16": return .int16
        case "Int32": return .int32
        case "Int64": return .int64
        case "Int128": return .int128
        case "Int256": return .int256
        case "UInt8": return .uint8
        case "UInt16": return .uint16
        case "UInt32": return .uint32
        case "UInt64": return .uint64
        case "UInt128": return .uint128
        case "UInt256": return .uint256
        case "Float32": return .float32
        case "Float64": return .float64
        case "String": return .string
        case "UUID": return .uuid
        case "IPv4": return .ipv4
        case "IPv6": return .ipv6
        case "Date": return .date
        case "Date32": return .date32
        case "Nothing": return .nothing
        case "JSON": return .json(parameters: peek() == "(" ? try rawParameters() : nil)
        case "FixedString":
            let length = try inParentheses { try $0.integer(in: 1...Int(Int32.max)) }
            return .fixedString(length)
        case "Decimal":
            return try inParentheses { parser in
                let precision = try parser.integer(in: 1...76)
                return .decimal(precision: precision, scale: parser.skip(",") ? try parser.integer(in: 0...precision) : 0)
            }
        case "Decimal32": return try decimal(precision: 9)
        case "Decimal64": return try decimal(precision: 18)
        case "Decimal128": return try decimal(precision: 38)
        case "Decimal256": return try decimal(precision: 76)
        case "DateTime":
            return .dateTime(timeZone: peek() == "(" ? try inParentheses { try $0.quoted("'") } : nil)
        case "DateTime64":
            guard peek() == "(" else { return .dateTime64(scale: 3, timeZone: nil) }
            return try inParentheses { parser in
                let scale = try parser.integer(in: 0...9)
                return .dateTime64(scale: scale, timeZone: parser.skip(",") ? try parser.quoted("'") : nil)
            }
        case "Enum8": return .enum8(try enumCases(in: -128...127))
        case "Enum16": return .enum16(try enumCases(in: -32_768...32_767))
        case "Nullable": return .nullable(try inParentheses { try $0.parseType() })
        case "LowCardinality": return .lowCardinality(try inParentheses { try $0.parseType() })
        case "Array": return .array(try inParentheses { try $0.parseType() })
        case "Map":
            return try inParentheses { parser in
                let key = try parser.parseType()
                try parser.expect(",")
                return .map(key: key, value: try parser.parseType())
            }
        case "Tuple":
            return .tuple(try inParentheses { parser in
                // The type of `SELECT tuple()`.
                if parser.peek() == ")" { return [] }
                return try parser.list { parser in
                    let name = try parser.elementName()
                    return .init(name: name, try parser.parseType())
                }
            })
        case "SimpleAggregateFunction":
            // Stored and sent as plain values; the function only matters when ClickHouse merges rows.
            return try inParentheses { parser in
                _ = try parser.identifier()
                if parser.peek() == "(" { _ = try parser.rawParameters() }
                try parser.expect(",")
                return try parser.parseType()
            }
        case "Point": return Self.point
        case "Ring", "LineString": return .array(Self.point)
        case "Polygon", "MultiLineString": return .array(.array(Self.point))
        case "MultiPolygon": return .array(.array(.array(Self.point)))
        default:
            throw CHError.unsupported("Type \(name) is not supported (in \(source))")
        }
    }

    /// The server never sends these, but it understands them in a query, whatever the case of the letters.
    private static let aliases = [
        "BOOLEAN": "Bool", "TINYINT": "Int8", "SMALLINT": "Int16", "INT": "Int32", "INTEGER": "Int32", "BIGINT": "Int64",
        "FLOAT": "Float32", "REAL": "Float32", "DOUBLE": "Float64", "TEXT": "String", "VARCHAR": "String", "CHAR": "String",
        "DEC": "Decimal", "NUMERIC": "Decimal", "TIMESTAMP": "DateTime"
    ]
    private static let point = CHType.tuple([.init(.float64), .init(.float64)])

    mutating func expectEnd() throws {
        guard peek() == nil else { throw error("unexpected \"\(rest)\"") }
    }

    private mutating func decimal(precision: Int) throws -> CHType {
        .decimal(precision: precision, scale: try inParentheses { try $0.integer(in: 0...precision) })
    }

    private mutating func enumCases(in range: ClosedRange<Int>) throws -> [CHType.EnumCase] {
        try inParentheses { parser in
            try parser.list { parser in
                let name = try parser.quoted("'")
                try parser.expect("=")
                return .init(name, Int16(try parser.integer(in: range)))
            }
        }
    }

    /// Reads the name in `Tuple(name Type)`, or returns nil and stays in place if the element has no name.
    private mutating func elementName() throws -> String? {
        _ = peek()
        if rest.unicodeScalars.first == "`" { return try quoted("`") }
        let start = rest
        let name = try identifier()
        if let next = peek(), !"(,)".contains(next) { return name }
        rest = start
        return nil
    }

    private mutating func inParentheses<T>(_ body: (inout CHTypeParser) throws -> T) throws -> T {
        try expect("(")
        let result = try body(&self)
        try expect(")")
        return result
    }

    private mutating func list<T>(_ item: (inout CHTypeParser) throws -> T) throws -> [T] {
        var items: [T] = []
        repeat { items.append(try item(&self)) } while skip(",")
        return items
    }

    /// The text between parentheses as is. Parentheses in quotes do not count.
    private mutating func rawParameters() throws -> String {
        try expect("(")
        var level = 1
        var mark: Character?
        var index = rest.startIndex
        while index < rest.endIndex {
            let character = rest[index]
            if let open = mark {
                if character == "\\" { index = rest.index(after: index) }
                if character == open { mark = nil }
                guard index < rest.endIndex else { break }
            } else if "'`\"".contains(character) {
                mark = character
            } else if character == "(" {
                level += 1
            } else if character == ")" {
                level -= 1
                if level == 0 {
                    let text = String(rest[..<index])
                    rest = rest[rest.index(after: index)...]
                    return text
                }
            }
            index = rest.index(after: index)
        }
        throw error("unbalanced parentheses")
    }

    private mutating func peek() -> Character? {
        rest = rest.drop { $0.isWhitespace }
        return rest.first
    }

    private mutating func skip(_ character: Character) -> Bool {
        _ = peek()
        // By scalars: Swift may have merged the character with an accent at the start of a name.
        guard let scalar = character.unicodeScalars.first, rest.unicodeScalars.first == scalar else { return false }
        rest.unicodeScalars.removeFirst()
        return true
    }

    private mutating func expect(_ character: Character) throws {
        guard skip(character) else { throw error("expected \"\(character)\" before \"\(rest)\"") }
    }

    private mutating func identifier() throws -> String {
        _ = peek()
        let name = rest.prefix { $0.isLetter || $0.isNumber || $0 == "_" }
        guard !name.isEmpty else { throw error("expected a name before \"\(rest)\"") }
        rest = rest[name.endIndex...]
        return String(name)
    }

    private mutating func integer(in range: ClosedRange<Int>) throws -> Int {
        _ = peek()
        let text = rest.prefix { $0 == "-" || $0.isNumber }
        guard let value = Int(text), range.contains(value) else { throw error("\"\(text)\" is out of range") }
        rest = rest[text.endIndex...]
        return value
    }

    private mutating func quoted(_ mark: Unicode.Scalar) throws -> String {
        try expect(Character(mark))
        var scalars = rest.unicodeScalars
        var result = String.UnicodeScalarView()
        while let scalar = scalars.popFirst() {
            if scalar == mark {
                rest = Substring(scalars)
                return String(result)
            }
            if scalar == "\\" {
                guard let escaped = scalars.popFirst() else { break }
                result.append(escapes[escaped] ?? escaped)
            } else {
                result.append(scalar)
            }
        }
        throw error("unterminated \(mark)")
    }
}
