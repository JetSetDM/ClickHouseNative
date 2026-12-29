import Foundation
import Testing
@testable import ClickHouseNative

@Suite struct ParameterTests {
    /// The text that is sent for a value of the given type.
    private func text(_ type: String, _ value: any CHValue) throws -> String {
        let parameters = try CHEncodedParameter.encode(["p": value], for: "SELECT {p:\(type)}", avoidsSettings: false).parameters
        return String(decoding: try #require(parameters.first).text, as: UTF8.self)
    }

    @Test func valuesBecomeText() throws {
        #expect(try text("UInt64", UInt64.max) == "18446744073709551615")
        #expect(try text("Int128", Int128.min) == "\(Int128.min)" && text("UInt128", UInt128.max) == "\(UInt128.max)")
        #expect(try text("Int256", CHInt256("-12345678901234567890123456789012345678901234567890")!) == "-12345678901234567890123456789012345678901234567890")
        #expect(try text("Float64", 0.1) == "0.1" && text("Float32", Float(0.1)) == "0.1" && text("Float64", -Double.infinity) == "-inf")
        #expect(try text("Bool", true) == "true" && text("UInt8", 7) == "7")
        #expect(try text("Decimal(10, 2)", "12.5") == "12.50" && text("Decimal64(3)", Decimal(string: "1.5")!) == "1.500")
        #expect(try text("String", "it's\ta \\ \n") == "it\\'s\\ta \\\\ \\n")
        #expect(try text("String", Data([0xFF, 0])).utf8.count == 5) // an invalid byte is shown as three
        #expect(try text("Nullable(String)", String?.none) == "\\N" && text("Nullable(String)", "NULL") == "NULL")
        #expect(try text("LowCardinality(Nullable(String))", String?.none) == "\\N" && text("LowCardinality(String)", "x") == "x")
        #expect(try text("Array(Nullable(String))", ["a'b", nil]) == "['a\\'b',NULL]")
        #expect(try text("Array(Array(UInt8))", [[1, 2], [], [3]]) == "[[1,2],[],[3]]")
        #expect(try text("Map(String, Array(Bool))", ["k": [true]]) == "{'k':[true]}")
        #expect(try text("Tuple(Float64, Float64)", CHPoint(x: 1.5, y: 2)) == "(1.5,2.0)" && text("Point", CHPoint(x: 0, y: 1)) == "(0.0,1.0)")
        #expect(try text("Enum8('a' = 1, '}' = 2)", "}") == "}" && text("Array(IPv4)", ["127.0.0.1"]) == "['127.0.0.1']")
        #expect(try text("Identifier", "users") == "users")
    }

    @Test func datesHaveNoTimeZone() throws {
        let date = Date(timeIntervalSince1970: 1_709_210_096.789)
        #expect(try text("Date", date) == "2024-02-29" && text("Array(Date32)", [date]) == "['2024-02-29']")
        #expect(try text("DateTime('Asia/Tokyo')", date) == "1709210096" && text("DateTime64(3)", date) == "1709210096.789")
        #expect(try text("DateTime64", date) == "1709210096.789" && text("DateTime64(0)", date) == "1709210097")
        #expect(try text("Array(DateTime)", [Date(timeIntervalSince1970: 5)]) == "['0000000005']")
        #expect(try text("DateTime64(3)", Date(timeIntervalSince1970: -1.25)) == "-0000000001.250")
        // The server would read it as 0.25.
        expectError("Parameter p", "1970") { try text("DateTime64(3)", Date(timeIntervalSince1970: -0.25)) }
        for (day, text) in [(0, "1970-01-01"), (-1, "1969-12-31"), (-25_567, "1900-01-01"), (11_016, "2000-02-29"), (120_529, "2299-12-31")] {
            #expect(try self.text("Date32", Date(timeIntervalSince1970: Double(day) * 86_400)) == text)
        }
    }

    @Test func wrongParametersAreErrors() {
        func encode(_ parameters: CHParameters, _ sql: String) throws -> [CHEncodedParameter] {
            try CHEncodedParameter.encode(parameters, for: sql, avoidsSettings: false).parameters
        }
        expectError("Parameter id", "300") { try encode(["id": 300], "SELECT {id:UInt8}") }
        expectError("Parameter id", "UInt8") { try encode(["id": "1"], "SELECT {id:UInt8}") }
        expectError("no placeholder", "{typo:Type}") { try encode(["typo": 1], "SELECT {id:UInt8}") }
        expectError("no placeholder") { try encode(["id": 1], "SELECT '{id:UInt8}' -- {id:UInt8}") }
        expectError("Parameter t", "Identifier") { try encode(["t": 1], "SELECT * FROM {t:Identifier}") }
        expectError("Parameter id", "Cannot parse") { try encode(["id": 1], "SELECT {id:Array(}") }
        expectError("differently") { try encode(["d": Date()], "SELECT {d:Date}, {d:DateTime}") }
        #expect(throws: Never.self) { try encode(["n": 5], "SELECT {n:UInt8} + {n:Int64}") }
    }

    @Test func placeholdersAreFoundOnlyInCode() {
        func find(_ sql: String) -> [String] { CHPlaceholder.all(in: sql).map { "\($0.name)|\($0.type)" } }
        #expect(find("SELECT {a:UInt8}, { b : Array(Tuple(x UInt8)) } FROM t") == ["a|UInt8", "b|Array(Tuple(x UInt8))"])
        #expect(find("SELECT 'it\\'s {a:UInt8}', 'it''s {a:UInt8}', `{a:UInt8}`, \"{a:UInt8}\" {b:UInt8}") == ["b|UInt8"])
        #expect(find("-- {a:UInt8}\n/* {a:UInt8} ' */ {b:Enum8('}' = 1)}") == ["b|Enum8('}' = 1)"])
        #expect(find("SELECT map('a', 1), {'a': 1}, 5 - 3, 6 / 2, {c:String}") == ["c|String"])
        #expect(find("SELECT $${a:UInt8}$$, $x$ $$ {a:UInt8} $x$, a$b, {d:Date} # {a:UInt8}\n, {e:Date}") == ["d|Date", "e|Date"])
        #expect(find("SELECT 'é' AS `ü`, {f:Float64}, $1, {g:Date}") == ["f|Float64", "g|Date"])
        #expect(find("SELECT {a:UInt8").isEmpty && find("SELECT 'abc").isEmpty && find("SELECT '\\").isEmpty && find("/* {a:Int8}").isEmpty)
    }

    @Test func namesOfSettingsAreAvoided() throws {
        let sql = "SELECT 'é {limit:UInt8}', limit FROM t LIMIT { limit : UInt8 } OFFSET {offset:UInt8} + {limit:UInt8} + {id:UInt8}"
        let parameters: CHParameters = ["limit": 1, "offset": 2, "id": 3]
        let old = try CHEncodedParameter.encode(parameters, for: sql, avoidsSettings: true)
        #expect(old.sql == "SELECT 'é {limit:UInt8}', limit FROM t "
            + "LIMIT { limit_parameter : UInt8 } OFFSET {offset_parameter:UInt8} + {limit_parameter:UInt8} + {id:UInt8}")
        #expect(Set(old.parameters.map(\.name)) == ["limit_parameter", "offset_parameter", "id"])
        let new = try CHEncodedParameter.encode(parameters, for: sql, avoidsSettings: false)
        #expect(new.sql == sql && Set(new.parameters.map(\.name)) == ["limit", "offset", "id"])
    }

    @Test func newNamesDoNotCollide() throws {
        let sql = "SELECT {limit:UInt8}, {limit_parameter:UInt8}"
        let encoded = try CHEncodedParameter.encode(["limit": 1, "limit_parameter": 2], for: sql, avoidsSettings: true)
        #expect(encoded.sql == "SELECT {limit_parameter_:UInt8}, {limit_parameter:UInt8}")
        #expect(Dictionary(uniqueKeysWithValues: encoded.parameters.map { ($0.name, $0.text) }) == ["limit_parameter_": [0x31], "limit_parameter": [0x32]])
        // Without a value for it, the server has to complain about the second one.
        #expect(try CHEncodedParameter.encode(["limit": 1], for: sql, avoidsSettings: true).parameters.map(\.name) == ["limit_parameter_"])
    }

    @Test func otherNamesOfTypes() throws {
        #expect(try text("int", 5) == "5" && text("Array(BIGINT)", [5]) == "[5]" && text("VARCHAR", "a") == "a" && text("Boolean", true) == "true")
        #expect(try text("Double", 0.5) == "0.5" && text("NUMERIC(5, 1)", "1.5") == "1.5")
        expectError("Parameter p", "Geometry") { try text("Geometry", "x") }
    }

    @Test func statementsThatNeedASession() {
        func find(_ sql: String) -> String? { CHPlaceholderScanner.sessionStatement(in: sql) }
        #expect(find("SET max_threads = 1") == "SET" && find("  \n-- comment\n/* another */ use db") == "USE")
        #expect(find("CREATE TEMPORARY TABLE t (a UInt8)") != nil && find("create or replace temporary table t (a UInt8)") != nil)
        #expect(find("BEGIN TRANSACTION") == "BEGIN" && find("SET ROLE admin") == "SET")
        for sql in [
            "SELECT 1", "", "(SELECT 1)", "SELECT 1 SETTINGS max_threads = 1", "CREATE TABLE set (a UInt8)", "CREATE OR REPLACE TABLE t (a UInt8)",
            "SETTINGS", "SET DEFAULT ROLE admin TO ann", "INSERT INTO t VALUES ('SET x = 1')", "/* SET a = 1 */ SELECT 1", "-- USE db"
        ] {
            #expect(find(sql) == nil, "\(sql)")
        }
    }
}
