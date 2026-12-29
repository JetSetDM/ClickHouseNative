import Foundation
import Testing
@testable import ClickHouseNative

@Suite struct RowTests {
    private func block(_ columns: (name: String, type: String, values: any CHColumnValues)...) throws -> CHBlock {
        try CHBlock(columns.map { try $0.values.makeColumn($0.name, CHType(parsing: $0.type)) })
    }

    /// Encodes models, sends them through the wire format and returns the resulting block.
    private func insert(_ rows: [some Encodable], _ types: KeyValuePairs<String, String>) throws -> CHBlock {
        let collector = CHRowCollector()
        for row in rows { try collector.append(row) }
        #expect(collector.names == types.map(\.key))
        return try roundtrip(types.enumerated().map { try collector.column(at: $0, type: CHType(parsing: $1.value)) })
    }

    // MARK: Reading

    @Test func valuesByNameAndPosition() throws {
        let row = try block(("id", "UInt32", [7]), ("user_name", "Nullable(String)", [String?.none])).rows[0]
        #expect(try row.value("id", as: Int.self) == 7 && row.value(at: 0, as: UInt64.self) == 7)
        #expect(try row.value("userName", as: String?.self) == nil)
        #expect(row["id"] as? UInt32 == 7 && row["user_name"] == nil && row["unknown"] == nil)
        expectError("user_name") { try row.value("nmae", as: Int.self) }
    }

    @Test func naturalValues() throws {
        let row = try block(
            ("text", "String", ["x"]), ("binary", "String", [Data([0xFF])]), ("list", "Array(Nullable(UInt8))", [[1, nil]]),
            ("map", "Map(String, Int64)", [["k": 5]]), ("price", "Decimal(9, 2)", ["1.50"]), ("kind", "LowCardinality(String)", ["a"])
        ).rows[0]
        #expect(row["text"] as? String == "x" && row["binary"] as? Data == Data([0xFF]) && row["kind"] as? String == "a")
        #expect((row["list"] as? [(any Sendable)?])?.first as? UInt8 == 1)
        #expect((row["map"] as? [(key: (any Sendable)?, value: (any Sendable)?)])?.first?.value as? Int64 == 5)
        #expect(row["price"] as? CHDecimal == CHDecimal("1.5"))
    }

    @Test func modelsOfCommonTypes() throws {
        struct Model: Decodable, Equatable {
            enum Status: String, Decodable { case active, blocked }
            let userId: Int, small: UInt8, score: Double, ok: Bool, text: String, at: Date, id: UUID, price: Decimal, raw: Data
            let status: Status, note: String?, missing: Int?, tags: [String], gaps: [Int?], counts: [String: Int], codes: [UInt64: String]
        }
        let date = Date(timeIntervalSince1970: 1_700_000_000), id = UUID()
        let row = try block(
            ("user_id", "UInt64", [42]), ("small", "UInt8", [2]), ("score", "Float64", [1.5]), ("ok", "Bool", [true]),
            ("text", "FixedString(4)", ["RU"]), ("at", "DateTime", [date]), ("id", "UUID", [id]), ("price", "Decimal(9, 2)", ["12.34"]),
            ("raw", "String", ["abcd"]), ("status", "Enum8('active' = 1, 'blocked' = 2)", ["blocked"]),
            ("note", "Nullable(String)", [String?.none]), ("tags", "Array(LowCardinality(String))", [["a", "b"]]),
            ("gaps", "Array(Nullable(Int32))", [[1, nil, 3]]), ("counts", "Map(String, UInt32)", [["x": 1]]),
            ("codes", "Map(UInt64, String)", [[5: "five"] as [UInt64: String]])
        ).rows[0]
        #expect(try row.decode(Model.self) == Model(
            userId: 42, small: 2, score: 1.5, ok: true, text: "RU", at: date, id: id, price: Decimal(string: "12.34")!, raw: Data("abcd".utf8),
            status: .blocked, note: nil, missing: nil, tags: ["a", "b"], gaps: [1, nil, 3], counts: ["x": 1], codes: [5: "five"]
        ))
    }

    @Test func nestedModels() throws {
        struct Point: Codable, Equatable { let x: Int, y: Int? }
        struct Model: Codable, Equatable { let point: Point, path: [Point], empty: [Point] }
        let models = [
            Model(point: Point(x: 1, y: nil), path: [Point(x: 2, y: 3), Point(x: 4, y: nil)], empty: []),
            Model(point: Point(x: 5, y: 6), path: [], empty: [])
        ]
        let point = "Tuple(x Int32, y Nullable(Int32))"
        let block = try insert(models, ["point": point, "path": "Array(\(point))", "empty": "Array(\(point))"])
        #expect(try block.rows.map { try $0.decode(Model.self) } == models)
    }

    @Test func scalarsComeFromTheFirstColumn() throws {
        let row = try block(("count()", "UInt64", [3]), ("x", "String", ["y"])).rows[0]
        #expect(try row.decode(Int.self) == 3 && row.decode(Int?.self) == 3)
        #expect(try block(("m", "Nullable(Date)", [Date?.none])).rows[0].decode(Date?.self) == nil)
        #expect(try block(("a", "Array(UInt8)", [[1, 2]])).rows[0].decode([Int].self) == [1, 2])
    }

    @Test func decodeIfPresentKeepsElements() throws {
        struct Model: Decodable {
            var seen: [Int?] = []
            init(from decoder: any Decoder) throws {
                var items = try decoder.unkeyedContainer()
                while !items.isAtEnd { seen.append(try items.decodeIfPresent(Int.self)) }
            }
        }
        #expect(try block(("v", "Array(Nullable(Int64))", [[2, 4, nil, 9]])).rows[0].decode(Model.self).seen == [2, 4, nil, 9])
    }

    @Test func decodingProblemsNameTheField() throws {
        struct Small: Decodable { let v: UInt8 }
        func failure<T: Decodable>(_ type: T.Type, _ block: CHBlock) -> DecodingError? {
            let result = Result { try block.rows[0].decode(type) }
            guard case .failure(let error) = result else { return nil }
            return error as? DecodingError
        }
        guard case .typeMismatch(_, let context)? = failure(Small.self, try block(("v", "UInt64", [300]))) else {
            Issue.record("a number that does not fit must be a type mismatch")
            return
        }
        #expect(context.codingPath.map(\.stringValue) == ["v"] && context.debugDescription.contains("300"))
        if case .valueNotFound? = failure(Small.self, try block(("v", "Nullable(UInt8)", [Int?.none]))) {} else { Issue.record("NULL") }
        if case .keyNotFound? = failure(Small.self, try block(("w", "UInt8", [1]))) {} else { Issue.record("missing column") }
        if case .typeMismatch? = failure(Small.self, try block(("v", "String", ["1"]))) {} else { Issue.record("text is not a number") }
    }

    // MARK: Collecting models for an INSERT

    @Test func modelsBecomeColumns() throws {
        struct Model: Encodable {
            enum Kind: String, Encodable { case a, b }
            let id: Int, name: String?, kind: Kind, tags: [String], attributes: [String: Int]
        }
        let collector = CHRowCollector()
        try collector.append(Model(id: 1, name: nil, kind: .a, tags: [], attributes: ["x": 1]))
        try collector.append(Model(id: 2, name: "two", kind: .b, tags: ["t"], attributes: [:]))
        // A property that is nil in the first row still becomes a column.
        #expect(collector.names == ["id", "name", "kind", "tags", "attributes"])
        #expect(try collector.column(at: 0, type: .uint16).values(as: Int.self) == [1, 2])
        #expect(try collector.column(at: 1, type: .lowCardinality(.nullable(.string))).values(as: String?.self) == [nil, "two"])
        #expect(try collector.column(at: 2, type: .enum8([.init("a", 1), .init("b", 2)])).values(as: String.self) == ["a", "b"])
        #expect(try collector.column(at: 3, type: .array(.string)).values(as: [String].self) == [[], ["t"]])
        #expect(try collector.column(at: 4, type: .map(key: .string, value: .int8)).values(as: [String: Int].self) == [["x": 1], [:]])
        expectError("name", "Nullable") { try collector.column(at: 1, type: .string) }
        #expect(throws: CHError.self) { try collector.column(at: 0, type: .string) }
    }

    @Test func rowsWithoutNamesAreRejected() {
        #expect(throws: EncodingError.self) { try CHRowCollector().append(5) }
        #expect(throws: EncodingError.self) { try CHRowCollector().append([1, 2]) }
    }

    // MARK: Names

    @Test func similarNamesAreNotMixedUp() throws {
        let names = CHNames(["a_b", "ab", "UserId", "last_url_seen"])
        #expect(names.index(of: "ab") == 1 && names.index(of: "a_b") == 0 && names.index(of: "aB") == 0)
        #expect(names.index(of: "userid") == 2 && names.index(of: "userID") == 2 && names.index(of: "lastURLSeen") == 3)
        // Both would fit, so neither does.
        #expect(CHNames(["foo_BAR", "foobar"]).index(of: "FOO_bar") == nil && names.index(of: "nope") == nil)
        #expect(CHNames(["\u{e9}", "e\u{301}"]).index(of: "e\u{301}") == 1)

        struct Pair: Codable, Equatable { let a_b: Int, ab: Int }
        struct Model: Codable, Equatable { let pair: Pair }
        let model = Model(pair: Pair(a_b: 1, ab: 2))
        #expect(try insert([model], ["pair": "Tuple(a_b Int32, ab Int32)"]).rows[0].decode(Model.self) == model)
        #expect(throws: CHError.self) { try insert([model], ["pair": "Tuple(ab Int32, other Int32)"]) }
    }

    // MARK: Encoders that do unusual things

    private struct Custom: Encodable {
        enum Key: String, CodingKey { case id, list, inner }
        let encoding: @Sendable (inout KeyedEncodingContainer<Key>) throws -> Void

        func encode(to encoder: any Encoder) throws {
            var container = encoder.container(keyedBy: Key.self)
            try encoding(&container)
        }
    }

    @Test func rowsWithoutValuesStillCount() throws {
        let rows = [1, nil, 3].map { id in Custom { if let id { try $0.encode(id, forKey: .id) } } }
        #expect(try insert(rows, ["id": "Nullable(UInt8)"]).column("id", as: Int?.self) == [1, nil, 3])
    }

    @Test func aPropertyEncodedTwiceIsAnError() {
        #expect(throws: EncodingError.self) {
            try CHRowCollector().append(Custom { try $0.encode(7, forKey: .id); try $0.encode(8, forKey: .id) })
        }
        #expect(throws: EncodingError.self) {
            try CHRowCollector().append(Custom { container in
                try container.encode(7, forKey: .inner)
                var nested = container.nestedContainer(keyedBy: Custom.Key.self, forKey: .inner)
                try nested.encode(8, forKey: .id)
            })
        }
    }

    @Test func emptyNestedContainersKeepTheirPlace() throws {
        let row = Custom { container in
            var list = container.nestedUnkeyedContainer(forKey: .list)
            _ = list.nestedContainer(keyedBy: Custom.Key.self)
            var second = list.nestedContainer(keyedBy: Custom.Key.self)
            try second.encode(5, forKey: .id)
        }
        let block = try insert([row, Custom { _ = $0.nestedUnkeyedContainer(forKey: .list) }], ["list": "Array(Tuple(id Nullable(UInt8)))"])
        struct Item: Decodable, Equatable { let id: Int? }
        struct Model: Decodable, Equatable { let list: [Item] }
        #expect(try block.rows.map { try $0.decode(Model.self) } == [Model(list: [Item(id: nil), Item(id: 5)]), Model(list: [])])
    }

    @Test func wideIntegersAndDriverTypesInModels() throws {
        struct Model: Codable, Equatable {
            let a: Int128, b: UInt128?, c: [Int128], d: CHDecimal, e: CHInt256?, f: CHPairs<String, Int>, g: CHPoint
        }
        let models = [
            Model(a: .min, b: .max, c: [1, .max], d: CHDecimal("1.5")!, e: .max, f: CHPairs([("k", 1), ("k", 2)]), g: CHPoint(x: 1, y: 2)),
            Model(a: 0, b: nil, c: [], d: 0, e: nil, f: CHPairs([]), g: CHPoint(x: 0, y: 0))
        ]
        let types: KeyValuePairs = [
            "a": "Int128", "b": "Nullable(UInt128)", "c": "Array(Int128)", "d": "Decimal(76, 2)", "e": "Nullable(Int256)", "f": "Map(String, UInt8)", "g": "Point"
        ]
        #expect(try insert(models, types).rows.map { try $0.decode(Model.self) } == models)
    }

    @Test func dictionariesOfModels() throws {
        enum Status: String, Codable { case active, blocked }
        struct Point: Codable, Equatable { let x: Int }
        struct Model: Codable, Equatable { let byName: [String: Point], byID: [UInt64: Status], byStatus: [Status: [Point]] }
        let models = [
            Model(byName: ["a": Point(x: 1), "b": Point(x: 2)], byID: [7: .active, 8: .blocked], byStatus: [.active: [Point(x: 3)]]),
            Model(byName: [:], byID: [:], byStatus: [:])
        ]
        let types: KeyValuePairs = [
            "byName": "Map(String, Tuple(x Int32))", "byID": "Map(UInt64, Enum8('active' = 1, 'blocked' = 2))", "byStatus": "Map(String, Array(Tuple(x Int32)))"
        ]
        #expect(try insert(models, types).rows.map { try $0.decode(Model.self) } == models)

        let repeated = try block(("byID", "Map(UInt64, String)", [CHPairs([(UInt64(1), "active"), (1, "blocked")])])).rows[0]
        struct Statuses: Decodable { let byID: [UInt64: Status] }
        #expect(throws: DecodingError.self) { try repeated.decode(Statuses.self) }

        // As the first column, with or without models inside.
        let row = try insert(models, types).rows[0]
        #expect(try row.decode([String: Point].self) == models[0].byName)
        let numbers = try block(("m", "Map(String, UInt8)", [["a": 1]])).rows[0]
        #expect(try numbers.decode([String: Int].self) == ["a": 1])
    }

    @Test func keysThatBecomeEqualAreNotLost() throws {
        struct Point: Codable, Equatable { let x: Int }
        // Both are 1 for Swift if text is taken for a number.
        let text = try block(("m", "Map(String, Array(UInt8))", [CHPairs([("1", [1]), ("01", [2])])])).rows[0]
        #expect(throws: DecodingError.self) { try text.decode([Int: [Int]].self) }
        // These differ by a nanosecond, which `Date` cannot tell apart.
        let points = try CHColumn("m", tuple: [CHColumn("x", .uint8, [1, 2])])
        let times = CHColumn(type: .dateTime64(scale: 9, timeZone: nil), storage: .int64([1_700_000_000_000_000_001, 1_700_000_000_000_000_002]))
        let map = CHColumn(name: "m", type: .map(key: times.type, value: points.type), storage: .map(ends: [2], keys: times.storage, values: points.storage))
        #expect(throws: DecodingError.self) { try CHBlock([map]).rows[0].decode([Date: Point].self) }
    }

    @Test func tableNamesAreQuoted() {
        #expect(ClickHouseClient.quoteTable("users", nil) == "`users`" && ClickHouseClient.quoteTable("db.users", nil) == "`db`.`users`")
        #expect(ClickHouseClient.quoteTable("a.b", "db") == "`db`.`a.b`")
        #expect(ClickHouseClient.quoteTable("users; DROP TABLE x", nil) == "`users; DROP TABLE x`")
        for name in ["`a`; DROP TABLE x -- `", "a`\u{301}; DROP TABLE x"] {
            let quoted = ClickHouseClient.quoteTable(name, nil)
            #expect(quoted.unicodeScalars.filter { $0 == "`" }.count - 2 == quoted.unicodeScalars.filter { $0 == "\\" }.count, "\(quoted)")
        }
    }
}
