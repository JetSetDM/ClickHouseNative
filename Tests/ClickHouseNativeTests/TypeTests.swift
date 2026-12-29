import Testing
@testable import ClickHouseNative

@Suite struct TypeTests {
    @Test(arguments: [
        "Bool", "Int128", "UInt256", "Float64", "Decimal(76, 10)", "String", "FixedString(16)", "UUID", "IPv4", "IPv6",
        "Date", "Date32", "DateTime", "DateTime('Asia/Tokyo')", "DateTime64(3)", "DateTime64(9, 'UTC')",
        "Enum8('a' = -1, 'b' = 2)", #"Enum16('it\'s' = 1, 'back\\slash' = 2, 'new\nline' = 300)"#,
        "Nullable(Nothing)", "Array(Nullable(String))", "LowCardinality(Nullable(String))",
        "Map(String, Array(Tuple(UInt8, String)))", "Tuple(a UInt8, b Array(String))", "Tuple(`my name` UInt8, `x)` String)",
        "Tuple()", "JSON", "JSON(max_dynamic_paths=8, `a)b` UInt32, SKIP REGEXP '\\'(x')", "Array(JSON(a UInt8))"
    ])
    func namesSurviveParsing(name: String) throws {
        #expect(try CHType(parsing: name).description == name)
    }

    @Test func aliasesAreReplaced() throws {
        #expect(try CHType(parsing: "SimpleAggregateFunction(sum, UInt64)") == .uint64)
        #expect(try CHType(parsing: "SimpleAggregateFunction(groupArrayArray(10), Array(String))") == .array(.string))
        #expect(try CHType(parsing: "Ring").description == "Array(Tuple(Float64, Float64))")
    }

    @Test(arguments: [
        "", "Array", "Array(", "Array(String", "Array(String))", "Enum8('a' = 128)", "Enum8('a)", "FixedString(0)", "FixedString(-1)",
        "Decimal(77, 0)", "Decimal(5, 6)", "DateTime64(10)", "Map(String)", "JSON(a UInt8", "Tuple(`a UInt8)",
        "Nullable(Nullable(UInt8))", "Nullable(Array(UInt8))", "LowCardinality(LowCardinality(UInt8))", "LowCardinality(Array(UInt8))"
    ])
    func malformedNamesAreRejected(name: String) {
        #expect(throws: CHError.self) { try CHType(parsing: name) }
    }

    @Test func unknownTypesAreNamedInTheError() {
        expectError("AggregateFunction") { try CHType(parsing: "Array(AggregateFunction(sum, UInt8))") }
    }

    @Test func deepNestingDoesNotOverflowTheStack() {
        let name = String(repeating: "Array(", count: 50_000) + "UInt8" + String(repeating: ")", count: 50_000)
        #expect(throws: CHError.self) { try CHType(parsing: name) }
        let reasonable = String(repeating: "Array(", count: 30) + "UInt8" + String(repeating: ")", count: 30)
        #expect(throws: Never.self) { try CHType(parsing: reasonable) }
    }

    @Test func quotesCannotHideBehindAccents() throws {
        // Swift merges the quote with the accent into one character, ClickHouse reads bytes.
        #expect(Array(quote("a`\u{301}b", with: "`").utf8) == Array("`a\\`\u{301}b`".utf8))
        #expect(quote("a\r\nb", with: "'") == #"'a\r\nb'"#)
        let type = CHType.enum8([.init("a'\u{301}", 1), .init("\u{301}", 2)])
        #expect(try CHType(parsing: type.description) == type)
        let tuple = CHType.tuple([.init(name: "\u{301}`x", .uint8)])
        #expect(try CHType(parsing: tuple.description) == tuple)
    }

    @Test(arguments: [
        CHType.fixedString(0), .decimal(precision: -1, scale: 0), .decimal(precision: 9, scale: 80), .dateTime64(scale: 20, timeZone: nil),
        .dateTime64(scale: -1, timeZone: nil), .enum8([.init("a", 200)]), .enum8([]), .array(.fixedString(-1))
    ])
    func typesMadeByHandAreChecked(type: CHType) {
        #expect(throws: CHError.self) { try CHColumn("c", type, [""]) }
        #expect(throws: CHError.self) { try CHColumn("c", type, [[String]]()) }
    }
}
