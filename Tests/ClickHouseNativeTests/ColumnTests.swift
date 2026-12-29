import Foundation
import Testing
@testable import ClickHouseNative

@Suite struct ColumnTests {
    private func check<T: CHValue & Equatable>(_ type: String, _ values: [T], sourceLocation: SourceLocation = #_sourceLocation) throws {
        let column = try roundtrip(type, values)
        #expect(try column.values() == values, "\(type)", sourceLocation: sourceLocation)
        #expect(try values.indices.map { try column.value(at: $0, as: T.self) } == values, "\(type) by row", sourceLocation: sourceLocation)
        #expect(try column.values(as: T?.self) == values, "\(type) as optional", sourceLocation: sourceLocation)
        guard !type.hasPrefix("Array"), !type.hasPrefix("Map"), !type.hasPrefix("Tuple") else { return }
        let optional: [T?] = [nil] + values.flatMap { [$0, nil] }
        #expect(try roundtrip("Nullable(\(type))", optional).values() == optional, "Nullable(\(type))", sourceLocation: sourceLocation)
        #expect(try roundtrip("Array(Nullable(\(type)))", [optional, [], optional]).values() == [optional, [], optional], sourceLocation: sourceLocation)
        guard !type.hasPrefix("JSON") else { return }
        #expect(try roundtrip("LowCardinality(\(type))", values + values).values() == values + values, sourceLocation: sourceLocation)
        let nullable = optional + optional
        #expect(try roundtrip("LowCardinality(Nullable(\(type)))", nullable).values() == nullable, sourceLocation: sourceLocation)
    }

    @Test func numbersKeepTheirType() throws {
        try check("Int8", [Int8.min, 0, .max])
        try check("Int16", [Int16.min, 0, .max])
        try check("Int32", [Int32.min, 0, .max])
        try check("Int64", [Int64.min, 0, .max])
        try check("Int128", [Int128.min, 0, .max])
        try check("Int256", [CHInt256.min, -1, .max])
        try check("UInt8", [UInt8.min, 7, .max])
        try check("UInt16", [UInt16.min, 7, .max])
        try check("UInt32", [UInt32.min, 7, .max])
        try check("UInt64", [UInt64.min, 7, .max])
        try check("UInt128", [UInt128.min, 7, .max])
        try check("UInt256", [CHUInt256.max, 0, 7])
        try check("Float32", [Float.infinity, -0.5, .leastNonzeroMagnitude])
        try check("Float64", [Double.infinity, -0.5, .greatestFiniteMagnitude])
        try check("Bool", [true, false, true])
        #expect(try roundtrip("Float64", [Double.nan]).values(as: Double.self)[0].isNaN)
    }

    @Test func decimalsAreExact() throws {
        for (type, digits) in [("Decimal(9, 2)", 7), ("Decimal(18, 2)", 16), ("Decimal(38, 2)", 36), ("Decimal(76, 2)", 74)] {
            let largest = CHDecimal(String(repeating: "9", count: digits) + ".99")!
            try check(type, [largest, CHDecimal("-0.01")!, 0])
            #expect(throws: CHError.self, "\(type)") { try roundtrip(type, [CHDecimal("1" + String(repeating: "0", count: digits))!]) }
        }
        #expect(try roundtrip("Decimal(9, 2)", ["1.005", "-1.005", "7"]).values(as: String.self) == ["1.01", "-1.01", "7.00"])
        try check("Decimal(20, 4)", [Decimal(string: "12.3456")!])
        #expect(try roundtrip("Decimal(9, 1)", [1.5].map { Decimal($0) }).values(as: Double.self) == [1.5])
        #expect(throws: CHError.self) { try roundtrip("Decimal(76, 0)", [String(repeating: "7", count: 60)]).values(as: Decimal.self) }
    }

    @Test func textAndBytes() throws {
        try check("String", ["", "ünïcödé 😀", String(repeating: "x", count: 300), "a\0b"])
        try check("String", [Data([0xFF, 0x00]), Data()])
        try check("FixedString(3)", ["abc", "d", ""])
        try check("JSON", ["{}", #"{"a":1}"#])
        try check("Enum8('no' = -1, 'yes' = 1)", ["yes", "no"])
        try check("Enum16('big' = 300)", ["big"])
        try check("UUID", [UUID(), UUID(uuidString: "61F0C404-5CB3-11E7-907B-A6006AD3DBA0")!])
        try check("IPv4", ["1.2.3.4", "0.0.0.0", "255.255.255.255"])
        try check("IPv6", ["::", "fe80::1", "2001:db8::ff00:42:8329"])
        #expect(try roundtrip("FixedString(3)", ["d"]).values(as: Data.self) == [Data([0x64, 0, 0])])
        #expect(try roundtrip("IPv4", ["1.2.3.4"]).values(as: UInt32.self) == [0x0102_0304])
        expectError("Data") { try roundtrip("String", [Data([0xFF])]).values(as: String.self) }
    }

    @Test func dates() throws {
        let day = Date(timeIntervalSince1970: 86_400 * 20_000)
        try check("Date", [day, Date(timeIntervalSince1970: 0)])
        try check("Date32", [day, Date(timeIntervalSince1970: -86_400 * 1_000)])
        try check("DateTime('UTC')", [Date(timeIntervalSince1970: 1_767_225_600)])
        try check("DateTime64(3)", [Date(timeIntervalSince1970: 1_767_225_600.25), Date(timeIntervalSince1970: -0.25)])
        // Before 1970 the day is still rounded down.
        #expect(try roundtrip("Date32", [Date(timeIntervalSince1970: -43_200)]).values(as: Int.self) == [-1])
        // The ticks give access to all nine digits and to the numbers behind dates.
        #expect(try roundtrip("DateTime64(9)", [Int64(1_767_225_600_123_456_789)]).values(as: Int64.self) == [1_767_225_600_123_456_789])
        for microseconds in [1_767_225_600_123_456, 1_767_225_600_999_999, -1] as [Int64] {
            let date = try roundtrip("DateTime64(6)", [microseconds]).value(at: 0, as: Date.self)
            #expect(try roundtrip("DateTime64(6)", [date]).values(as: Int64.self) == [microseconds])
        }
        for seconds in [Double(Int64.max).nextDown, .infinity, -.infinity, .nan] {
            for type in ["Date", "Date32", "DateTime", "DateTime64(0)", "DateTime64(9)"] {
                #expect(throws: CHError.self, "\(seconds) as \(type)") { try roundtrip(type, [Date(timeIntervalSinceReferenceDate: seconds)]) }
            }
        }
        for raw in [Int64.min, .max] { _ = try roundtrip("DateTime64(0)", [raw]).value(at: 0, as: Date.self) }
    }

    @Test func collections() throws {
        try check("Array(UInt64)", [[1, 2], [], [3]] as [[UInt64]])
        try check("Array(Array(LowCardinality(String)))", [[["a", "b"], []], [], [["a"]]])
        try check("Map(String, UInt8)", [["a": 1, "b": 2], [:]] as [[String: UInt8]])
        try check("Map(LowCardinality(String), Array(Nullable(Int32)))", [["k": [1, nil]], [:]] as [[String: [Int32?]]])
        #expect(try roundtrip("Array(LowCardinality(String))", [[String]()]).values(as: [String].self) == [[]])
        #expect(try roundtrip("Array(Nothing)", [[Int?]()]).values(as: [Int?].self) == [[]])
    }

    @Test func repeatedMapKeysAreNotLost() throws {
        let pairs = CHPairs([("k", 1), ("k", 2), ("z", 3)])
        let column = try roundtrip("Map(String, UInt8)", [pairs])
        #expect(try column.values(as: CHPairs<String, Int>.self) == [pairs])
        expectError("CHPairs") { try column.values(as: [String: Int].self) }
    }

    @Test func tuplesAreReadByElement() throws {
        let type = try CHType(parsing: "Tuple(id UInt8, name Nullable(String))")
        let id = try CHColumn("", .uint8, [1, 2]), name = try CHColumn("", .nullable(.string), ["a", nil])
        let column = try roundtrip([CHColumn(name: "t", type: type, storage: .tuple(count: 2, [id.storage, name.storage]))]).columns[0]
        #expect(column.elements.map(\.name) == ["id", "name"])
        #expect(try column.elements[1].values(as: String?.self) == ["a", nil])
    }

    @Test func integersConvertOnlyIfTheyFit() throws {
        let column = try roundtrip("UInt64", [1, 300])
        #expect(try column.values(as: Int.self) == [1, 300] && column.values(as: Int128.self) == [1, 300])
        #expect(try column.value(at: 0, as: UInt8.self) == 1)
        expectError("300") { try column.values(as: UInt8.self) }
        #expect(throws: CHError.self) { try roundtrip("Int8", [128]) }
        #expect(throws: CHError.self) { try roundtrip("UInt32", [-1]) }
        #expect(throws: CHError.self) { try roundtrip("Float32", [16_777_217]) }
        #expect(throws: CHError.self) { try roundtrip("Float32", [1e300]) }
        #expect(throws: CHError.self) { try roundtrip("Bool", [2]) }
    }

    @Test func wrongValuesAreRejectedInsteadOfReplaced() {
        #expect(throws: CHError.self) { try roundtrip("UInt64", ["12"]) }
        #expect(throws: CHError.self) { try roundtrip("UInt64", [1.5]) }
        #expect(throws: CHError.self) { try roundtrip("String", [12]) }
        #expect(throws: CHError.self) { try roundtrip("UUID", ["not-a-uuid"]) }
        #expect(throws: CHError.self) { try roundtrip("IPv4", ["300.1.1.1"]) }
        #expect(throws: CHError.self) { try roundtrip("IPv6", [Data([1, 2])]) }
        #expect(throws: CHError.self) { try roundtrip("Enum8('a' = 1)", ["b"]) }
        #expect(throws: CHError.self) { try roundtrip("Enum8('a' = 1)", [2]) }
        #expect(throws: CHError.self) { try roundtrip("Decimal(9, 2)", ["12abc"]) }
        #expect(throws: CHError.self) { try roundtrip("FixedString(2)", ["abc"]) }
        #expect(throws: CHError.self) { try roundtrip("Array(Int32)", [1]) }
        #expect(throws: CHError.self) { try CHBlock([CHColumn("a", .uint8, [1]), CHColumn("b", .uint8, [1, 2])]) }
    }

    @Test func nullNeedsAnOptional() throws {
        #expect(throws: CHError.self) { try roundtrip("UInt8", [1, nil]) }
        for type in ["Nullable(String)", "LowCardinality(Nullable(String))"] {
            let column = try roundtrip(type, ["a", nil])
            expectError("NULL") { try column.values(as: String.self) }
            #expect(try column.value(at: 0, as: String.self) == "a")
            #expect(throws: CHError.self) { try column.value(at: 1, as: String.self) }
            #expect(column.isNull(at: 1) && !column.isNull(at: 0))
        }
        #expect(try roundtrip("Nullable(Nothing)", [Int?.none, nil]).values(as: Int?.self) == [nil, nil])
    }

    @Test func rawRepresentableTypesNeedNoCode() throws {
        let column = try roundtrip("LowCardinality(String)", [Status.active, .blocked, .active])
        #expect(try column.values(as: Status.self) == [.active, .blocked, .active])
        #expect(throws: CHError.self) { try roundtrip("String", ["unknown"]).values(as: Status.self) }
    }

    enum Status: String, CHValue { case active, blocked }

    // MARK: Accents, unused keys and other traps

    @Test func enumLabelsAreComparedByBytes() throws {
        let composed = "\u{e9}", decomposed = "e\u{301}"
        let type = CHType.enum8([.init(composed, 1), .init(decomposed, 2)])
        #expect(try CHColumn("c", type, [decomposed, composed]).values(as: Int.self) == [2, 1])
    }

    @Test func unusedDictionaryKeysAreNotConverted() throws {
        // Servers put an empty string first and may keep keys of rows that were filtered out.
        func column(_ type: CHType, _ keys: [String], _ indexes: [UInt32], isNullable: Bool) throws -> CHColumn {
            CHColumn(name: "c", type: type, storage: .dictionary(indexes: indexes, keys: try CHColumn("", .string, keys).storage, isNullable: isNullable))
        }
        let plain = try column(.lowCardinality(.string), ["", "active", "gone", "blocked"], [1, 3, 1], isNullable: false)
        #expect(try plain.values(as: Status.self) == [.active, .blocked, .active] && plain.values(as: Status?.self) == [.active, .blocked, .active])
        let nullable = try column(.lowCardinality(.nullable(.string)), ["", "", "active"], [2, 0], isNullable: true)
        #expect(try nullable.values(as: Status?.self) == [.active, nil])
        let nested = CHColumn(name: "c", type: .array(.lowCardinality(.string)), storage: .array(ends: [1, 3], plain.storage))
        #expect(try nested.value(at: 0, as: [Status].self) == [.active] && nested.values(as: [Status].self) == [[.active], [.blocked, .active]])
    }

    @Test func numbersAreNotLostOnTheWay() throws {
        let wide = try CHColumn("c", .float64, [1e300, 1e-60, .infinity, 0])
        #expect(throws: CHError.self) { try wide.value(at: 0, as: Float.self) }
        #expect(throws: CHError.self) { try wide.value(at: 1, as: Float.self) }
        #expect(try wide.value(at: 2, as: Float.self) == .infinity && wide.value(at: 3, as: Float.self) == 0)
        #expect(throws: CHError.self) { try CHColumn("c", .float32, [1e-60]) }
        #expect(throws: CHError.self) { try CHColumn("c", .uint8, [2]).values(as: Bool.self) }
        #expect(throws: CHError.self) { try CHColumn("c", .ipv4, ["1.2.3.4\0junk"]) }
        let large = CHInt256(exactly: UInt128.max)!
        #expect(try CHColumn("c", .uint128, [large]).values(as: UInt128.self) == [.max])
        #expect(try CHColumn("c", .decimal(precision: 76, scale: 2), [large]).values(as: String.self) == ["\(UInt128.max).00"])
    }

    @Test func rowsOutOfRangeAreErrors() throws {
        for column in [try CHColumn("c", .uuid, [UUID()]), try CHColumn("c", .nullable(.string), ["x"]), try CHColumn("c", .uint8, [1])] {
            #expect(throws: CHError.self) { try column.value(at: 1, as: String?.self) }
            #expect(throws: CHError.self) { try column.value(at: -1, as: String?.self) }
        }
    }

    @Test func emptyArraysAndTuplesOfTheServer() throws {
        #expect(try roundtrip("Array(Nothing)", [[Int?]()]).values(as: [Int].self) == [[]])
        let empty = CHColumn(name: "c", type: .tuple([]), storage: .tuple(count: 2, []))
        #expect(try roundtrip([empty, CHColumn("d", .uint8, [1, 2])]).column("d", as: Int.self) == [1, 2])
    }

    @Test func pointsAndPlainTuples() throws {
        let points = [CHPoint(x: 1, y: 2.5), CHPoint(x: -1, y: 0)]
        let column = try roundtrip("Point", points)
        #expect(try column.values(as: CHPoint.self) == points && column.values(as: [Double].self) == [[1, 2.5], [-1, 0]])
        #expect(try roundtrip("Polygon", [[points, []]]).values(as: [[CHPoint]].self) == [[points, []]])
        #expect(throws: CHError.self) { try roundtrip("Point", [[1.0]]) }
        let tuple = try CHColumn("t", tuple: [CHColumn("id", .uint8, [1, 2]), CHColumn("name", .string, ["a", "b"])])
        #expect(tuple.type.description == "Tuple(id UInt8, name String)" && tuple.count == 2)
        #expect(throws: CHError.self) { try CHColumn("t", tuple: [CHColumn("a", .uint8, [1]), CHColumn("b", .uint8, [1, 2])]) }
    }

    @Test func memoryIsNotWasted() throws {
        // The strings of a tuple are followed by other data, which must not count as their size.
        let type = CHType.tuple([.init(.string), .init(.fixedString(1_000))])
        let strings = try CHColumn("", .string, [String](repeating: "", count: 1_000)), data = try CHColumn("", .fixedString(1_000), [String](repeating: "x", count: 1_000))
        let column = try roundtrip([CHColumn(name: "c", type: type, storage: .tuple(count: 1_000, [strings.storage, data.storage]))]).columns[0]
        guard case .strings(let read) = column.elements[0].storage else { Issue.record("expected strings"); return }
        #expect(read.bytes.capacity < 1_000)
    }

    // MARK: Conversion between column types

    private func convert<T: CHValue, R: CHValue & Equatable>(_ from: String, _ values: [T], _ to: String, as _: R.Type = R.self) throws -> [R] {
        try CHColumn("c", CHType(parsing: from), values).converted(to: CHType(parsing: to)).values()
    }

    @Test func convertedValuesKeepTheirMeaning() throws {
        let moment = Date(timeIntervalSince1970: 1_767_225_600.125)
        #expect(try convert("DateTime64(3)", [moment], "DateTime64(6)") == [moment])
        #expect(try convert("DateTime64(6)", [moment], "DateTime64(3)") == [moment])
        let day = Date(timeIntervalSince1970: 86_400 * 20_000)
        for target in ["Date32", "DateTime", "DateTime64(9)"] { #expect(try convert("Date", [day], target) == [day], "\(target)") }
        #expect(try convert("DateTime", [day], "Date") == [day])
        #expect(try convert("Enum8('a' = 1, 'b' = 2)", ["a", "b"], "Enum16('b' = 1, 'a' = 200)") == ["a", "b"])
        #expect(try convert("Enum8('a' = 1)", ["a"], "LowCardinality(String)") == ["a"])
        #expect(try convert("FixedString(4)", ["ab"], "String") == ["ab"] && convert("String", ["ab"], "FixedString(4)") == ["ab"])
        #expect(try convert("Decimal(9, 2)", ["1.50"], "Decimal(38, 1)") == ["1.5"])
        #expect(try convert("UInt128", [UInt128.max], "Nullable(UInt256)") == [CHUInt256(exactly: UInt128.max)])
        #expect(try convert("Int64", [1 << 53], "Float64") == [Double(1 << 53)])
        #expect(try convert("LowCardinality(Nullable(String))", ["1.2.3.4", nil], "Nullable(IPv4)") == ["1.2.3.4", nil])
        #expect(try convert("Array(LowCardinality(UInt32))", [[1, 2], []], "Array(Nullable(UInt64))") == [[1, 2], []] as [[UInt64?]])
        #expect(try convert("Map(String, UInt8)", [["a": 1]], "Map(LowCardinality(String), Int64)") == [["a": 1]] as [[String: Int64]])
        #expect(try convert("Nullable(String)", ["a", nil], "LowCardinality(Nullable(String))") == ["a", nil])
    }

    @Test func tuplesAreMatchedByName() throws {
        func convert(_ from: [String], to target: String) throws -> [Int] {
            let column = try CHColumn("t", tuple: from.enumerated().map { try CHColumn($1, .uint8, [$0 + 1]) })
            return try column.converted(to: CHType(parsing: target)).elements.flatMap { try $0.values(as: Int.self) }
        }
        #expect(try convert(["a", "b"], to: "Tuple(b UInt16, a UInt32)") == [2, 1])
        #expect(try convert(["a", "b"], to: "Tuple(a UInt16, b UInt32)") == [1, 2])
        // Without names the position is all there is.
        #expect(try convert(["", ""], to: "Tuple(b UInt16, a UInt32)") == [1, 2] && convert(["a", "b"], to: "Tuple(UInt16, UInt32)") == [1, 2])
        for target in ["Tuple(a UInt8, c UInt8)", "Tuple(a UInt8)", "Tuple(a UInt8, b UInt8, c UInt8)"] {
            #expect(throws: CHError.self, "\(target)") { try convert(["a", "b"], to: target) }
        }
        let nested = try CHColumn("n", .array(.tuple([.init(name: "x", .uint8), .init(name: "y", .uint8)])), [[[1, 2]], []])
        #expect(try nested.converted(to: CHType(parsing: "Array(Tuple(y UInt8, x UInt8))")).values(as: [[Int]].self) == [[[2, 1]], []])
    }

    @Test(arguments: [
        ("DateTime64(3)", "1", "DateTime"), ("Int64", "36028797018963969", "Float64"), ("UInt64", "300", "UInt8"), ("Decimal(9, 2)", "1.55", "Decimal(9, 1)"),
        ("String", "2001:db8:1111::1 x", "IPv6"), ("Enum8('a' = 1)", "1", "Enum8('b' = 1)"), ("UInt32", "5", "DateTime"), ("Int32", "5", "String"), ("UInt8", "2", "Bool")
    ])
    func convertingNeverLosesAnything(from: String, value: String, to: String) throws {
        let type = try CHType(parsing: from), number = Int64(value)
        let column = switch type {
        case .enum8, .dateTime64, .int64, .uint64, .uint32, .int32, .uint8: try CHColumn("c", type, [number!])
        default: try CHColumn("c", type, [value])
        }
        #expect(throws: CHError.self) { try column.converted(to: CHType(parsing: to)) }
        #expect(throws: CHError.self) { try CHColumn("c", .nullable(.uint8), [1, nil]).converted(to: .uint8) }
    }

    @Test func textLooksLikeAnAddressOnlyIfItIsOne() throws {
        // Sixteen characters are not the sixteen bytes of an address.
        #expect(try convert("String", ["2001:db8:1111::1"], "IPv6") == ["2001:db8:1111::1"])
    }

    @Test func largeBlocksAreSplit() throws {
        let block = try CHBlock([CHColumn("id", .uint64, Array(0..<3_000_000)), CHColumn("k", .lowCardinality(.string), (0..<3_000_000).map { "\($0 / 1_000)" })])
        let parts = Array(block.parts())
        #expect(parts.count == 3 && parts.reduce(0) { $0 + $1.rowCount } == 3_000_000)
        #expect(try parts[1].column("id", as: Int.self).first == parts[0].rowCount)
        #expect(try parts.last?.column("k", as: String.self).last == "2999")
        #expect(Array(CHBlock.empty.parts()).isEmpty)
    }
}
