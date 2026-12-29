import Foundation
import NIOCore
import Testing
@testable import ClickHouseNative

@Suite struct WireTests {
    /// One column of every layout.
    private func sampleColumns() throws -> [CHColumn] {
        func column<T: CHValue>(_ type: String, _ values: [T]) throws -> CHColumn { try CHColumn(type, CHType(parsing: type), values) }
        return [
            try column("Bool", [true, false, true]), try column("UInt16", [1, 2, 65_535]), try column("Int256", [1, -2, 3]),
            try column("Float32", [0.5, 1, 2]), try column("String", ["", "abc", String(repeating: "x", count: 300)]),
            try column("FixedString(3)", ["abc", "d", ""]), try column("Decimal(38, 5)", ["1.25", "-3", "0"]),
            try column("UUID", [UUID(), UUID(), UUID()]), try column("Nullable(String)", [nil, "x", nil]),
            try column("Nullable(Nothing)", [Int?.none, nil, nil]), try column("JSON", ["{}", "{\"a\":1}", "{}"]),
            try column("Array(Nullable(String))", [["a", nil], [], ["b"]]), try column("Array(Array(UInt8))", [[[1, 2], []], [], [[3]]]),
            try column("Map(String, Array(String))", [["k": ["v", "w"]], [:], ["z": []]]),
            try column("LowCardinality(String)", ["a", "b", "a"]), try column("Array(JSON)", [["{}"], [], ["{}", "{}"]]),
            try column("Array(LowCardinality(Nullable(String)))", [["a", nil, "a"], [], ["b"]])
        ]
    }

    @Test(arguments: [1, 7, 64, 1_000], [CHProtocol.oldestRevision, CHProtocol.revision])
    func blocksArriveInPieces(size: Int, revision: Int) throws {
        let block = try CHBlock(sampleColumns())
        let encoded = bytes { block.write(to: &$0, revision: revision) }
        var parser = CHBlockParser(revision: revision)
        var buffer = ByteBuffer()
        var result: CHBlock?
        var rest = (encoded + [5, 5])[...]
        while result == nil, !rest.isEmpty {
            buffer.writeBytes(rest.prefix(size))
            rest = rest.dropFirst(size)
            result = try parser.parse(&buffer)
        }
        #expect(Array(buffer.readableBytesView) + rest == [5, 5])
        #expect(try bytes { try #require(result).write(to: &$0, revision: revision) } == encoded)
    }

    @Test func corruptSizesAreErrors() throws {
        func parse(_ type: String, rows: UInt64 = 2, _ body: (inout CHWireWriter) -> Void) throws -> CHBlock? {
            var parser = CHBlockParser(revision: CHProtocol.oldestRevision)
            var buffer = ByteBuffer(bytes: bytes {
                $0.writeVarInt(0); $0.writeVarInt(1); $0.writeVarInt(rows); $0.writeString("c"); $0.writeString(type)
                body(&$0)
            })
            return try parser.parse(&buffer)
        }
        #expect(throws: CHError.self) { try parse("UInt64", rows: .max) { _ in } }
        #expect(throws: CHError.self) { try parse("UInt64", rows: UInt64(Int.max)) { _ in } }
        #expect(throws: CHError.self) { try parse("Array(UInt8)") { $0.writeInteger(5); $0.writeInteger(-1) } }
        #expect(throws: CHError.self) { try parse("Array(UInt8)") { $0.writeInteger(5); $0.writeInteger(1); $0.writeInteger(UInt8(0)) } }
        #expect(throws: CHError.self) { try parse("String") { $0.writeVarInt(.max) } }
        #expect(throws: CHError.self) { try parse("LowCardinality(String)") { $0.writeInteger(1); $0.writeInteger(1 << 8); $0.writeInteger(0) } }
        #expect(throws: CHError.self) {
            try parse("LowCardinality(UInt8)") {
                $0.writeInteger(1); $0.writeInteger(1 << 9); $0.writeInteger(1); $0.writeInteger(UInt8(9)); $0.writeInteger(2)
                $0.writeInteger(UInt8(0)); $0.writeInteger(UInt8(1))
            }
        }
        #expect(throws: CHError.self) {
            var parser = CHBlockParser(revision: CHProtocol.oldestRevision)
            var buffer = ByteBuffer(bytes: bytes { $0.writeVarInt(0); $0.writeVarInt(0); $0.writeVarInt(UInt64(Int.max)) })
            _ = try parser.parse(&buffer)
        }
        // The tenth byte of a VarInt has room for one bit.
        #expect(throws: CHError.self) { try parse("String") { $0.writeArray([UInt8](repeating: 0x80, count: 9) + [2]) } }
        // A plausible size only means that the data has not arrived yet.
        #expect(try parse("UInt64", rows: 1_000_000) { _ in } == nil)
        #expect(try parse("String", rows: UInt64(Int32.max)) { _ in } == nil)
    }

    @Test func nullColumnTakesOneBytePerRow() throws {
        var buffer = ByteBuffer(bytes: bytes {
            $0.writeVarInt(0); $0.writeVarInt(2); $0.writeVarInt(2)
            $0.writeString("a"); $0.writeString("Nullable(Nothing)"); $0.writeArray([1, 1] as [UInt8]); $0.writeArray([0x30, 0x30] as [UInt8])
            $0.writeString("b"); $0.writeString("UInt8"); $0.writeArray([7, 8] as [UInt8])
        })
        var parser = CHBlockParser(revision: CHProtocol.oldestRevision)
        #expect(try parser.parse(&buffer)?.column("b", as: Int.self) == [7, 8])
    }

    @Test func lowCardinalityMatchesTheServer() throws {
        let block = try CHBlock([CHColumn("c", .lowCardinality(.string), ["a", "b", "a"])])
        let expected = bytes {
            $0.writeArray([0, 1, 3] as [UInt8])          // block info, columns, rows
            $0.writeString("c")
            $0.writeString("LowCardinality(String)")
            $0.writeInteger(UInt64(1))                   // version
            $0.writeInteger(UInt64(1 << 9))              // UInt8 indexes with their own keys
            $0.writeInteger(UInt64(2))
            $0.writeString("a")
            $0.writeString("b")
            $0.writeInteger(UInt64(3))
            $0.writeArray([0, 1, 0] as [UInt8])
        }
        #expect(bytes { block.write(to: &$0, revision: CHProtocol.oldestRevision) } == expected)
        let wide = try CHColumn("c", .lowCardinality(.uint32), (0..<70_000).map { $0 % 66_000 })
        #expect(try roundtrip([wide]).columns[0].values(as: Int.self) == (0..<70_000).map { $0 % 66_000 })
    }

    @Test func binaryJSONIsExplained() {
        var buffer = ByteBuffer(bytes: bytes {
            $0.writeVarInt(0); $0.writeVarInt(1); $0.writeVarInt(1); $0.writeString("j"); $0.writeString("JSON"); $0.writeInteger(0)
        })
        var parser = CHBlockParser(revision: CHProtocol.oldestRevision)
        expectError("output_format_native_write_json_as_string") { try parser.parse(&buffer) }
    }

    /// Servers between 22.3 and 23.8 leave out zeros and empty strings if a column has many of them.
    @Test(arguments: [1, 3, 1_000]) func sparseColumnsAreFilled(size: Int) throws {
        func places(_ groups: [UInt64], last: UInt64, _ writer: inout CHWireWriter) {
            for group in groups { writer.writeVarInt(group) }
            writer.writeVarInt(last | 1 << 62)
        }
        let encoded = bytes {
            $0.writeVarInt(0); $0.writeVarInt(4); $0.writeVarInt(6)
            $0.writeString("n"); $0.writeString("UInt32"); $0.writeArray([1, 1] as [UInt8])
            places([1, 2], last: 1, &$0)
            $0.writeArray([7, 8] as [UInt32])
            $0.writeString("none"); $0.writeString("Enum8('a' = 5, 'zero' = 0)"); $0.writeArray([1, 1] as [UInt8])
            places([], last: 6, &$0)
            $0.writeString("t"); $0.writeString("Tuple(a String, b UInt8)"); $0.writeArray([1, 0, 1, 0] as [UInt8])
            places([0, 4], last: 0, &$0)
            $0.writeString("first"); $0.writeString("last")
            $0.writeArray([1, 2, 3, 4, 5, 6] as [UInt8])
            $0.writeString("usual"); $0.writeString("UInt8"); $0.writeArray([0, 1, 2, 3, 4, 5, 6] as [UInt8])
        }
        var parser = CHBlockParser(revision: CHProtocol.revision)
        var buffer = ByteBuffer()
        var result: CHBlock?
        var rest = encoded[...]
        while result == nil, !rest.isEmpty {
            buffer.writeBytes(rest.prefix(size))
            rest = rest.dropFirst(size)
            result = try parser.parse(&buffer)
        }
        let block = try #require(result)
        #expect(buffer.readableBytes == 0 && rest.isEmpty)
        #expect(try block.column("n", as: Int.self) == [0, 7, 0, 0, 8, 0])
        #expect(try block.column("none", as: String.self) == [String](repeating: "zero", count: 6))
        let tuple = try #require(block["t"])
        #expect(try tuple.elements[0].values(as: String.self) == ["first", "", "", "", "", "last"])
        #expect(try tuple.elements[1].values(as: Int.self) == [1, 2, 3, 4, 5, 6])
        #expect(try block.column("usual", as: Int.self) == [1, 2, 3, 4, 5, 6])
    }

    @Test func damagedSparseColumnsAreErrors() throws {
        for (groups, last) in [([7], 0), ([], 5), ([], 7), ([1, 2, 3], 1), ([UInt64(1) << 61], 0)] as [([UInt64], UInt64)] {
            var reader = ByteBuffer(bytes: bytes {
                for group in groups { $0.writeVarInt(group) }
                $0.writeVarInt(last | 1 << 62)
            })
            #expect(throws: CHError.self, "\(groups) \(last)") { try reader.consume { try CHLayout.readPlaces(6, &$0) } }
        }
        // Only simple types can be sparse. Others would end up with fewer rows than the block.
        for (kind, type) in [(3, "UInt8"), (1, "LowCardinality(String)"), (1, "Array(UInt8)"), (1, "Tuple(a UInt8)"), (1, "Nullable(UInt8)")] {
            expectError("Unknown layout") {
                var buffer = ByteBuffer(bytes: [UInt8(kind), 0, 0])
                return try buffer.consume { try CHLayout(for: CHType(parsing: type), reading: &$0) }
            }
        }
        func parse(rows: UInt64, _ places: [UInt8]) throws -> CHBlock? {
            var parser = CHBlockParser(revision: CHProtocol.revision)
            var buffer = ByteBuffer(bytes: bytes {
                $0.writeVarInt(0); $0.writeVarInt(1); $0.writeVarInt(rows); $0.writeString("c"); $0.writeString("UInt8")
                $0.writeArray([1, 1] as [UInt8]); $0.writeArray(places)
            })
            return try parser.parse(&buffer)
        }
        // More values than rows are noticed before all of them have arrived.
        #expect(throws: CHError.self) { try parse(rows: 5, [0, 0, 0, 0, 0, 0]) }
        // A few bytes must not take gigabytes of memory.
        #expect(throws: CHError.self) { try parse(rows: 1 << 30, bytes { $0.writeVarInt(1 << 30 | 1 << 62) }) }
    }

    // MARK: Compression

    @Test func framesAreSplitVerifiedAndRestored() throws {
        let payload = (0..<(3 << 20) + 17).map { UInt8(truncatingIfNeeded: $0 &* 31 >> 5) }
        var encoded = ByteBuffer()
        try CHCompressedFrame.write(ByteBuffer(bytes: payload), to: &encoded)
        let original = Array(encoded.readableBytesView)

        var output = ByteBuffer()
        var frames = 0
        while try CHCompressedFrame.read(from: &encoded, into: &output) { frames += 1 }
        #expect(frames == 4 && encoded.readableBytes == 0 && Array(output.readableBytesView) == payload)

        for position in [0, 15, 17, 40] {
            var damaged = original
            damaged[position] ^= 1
            var input = ByteBuffer(bytes: damaged), ignored = ByteBuffer()
            #expect(throws: CHError.self, "byte \(position)") { try CHCompressedFrame.read(from: &input, into: &ignored) }
        }
    }

    @Test func badFrameHeadersAreErrors() {
        func read(method: UInt8, _ sizes: [UInt8]) throws -> Bool {
            var input = ByteBuffer(bytes: [UInt8](repeating: 0, count: 16) + [method] + sizes), output = ByteBuffer()
            return try CHCompressedFrame.read(from: &input, into: &output)
        }
        let lz4 = CHCompressedFrame.methodLZ4
        #expect(throws: CHError.self) { try read(method: lz4, [9, 0, 0, 0, 0xFF, 0xFF, 0xFF, 0xFF]) }
        #expect(throws: CHError.self) { try read(method: lz4, [9, 0, 0, 0, 0xFF, 0xFF, 0xFF, 0x7F]) }
        #expect(throws: CHError.self) { try read(method: lz4, [1, 0, 0, 0, 1, 0, 0, 0]) }
        // 25 bytes must not be able to ask for 100 MB.
        let bomb = checksummed([lz4, 9, 0, 0, 0, 0, 0xE1, 0xF5, 0x05])
        #expect(throws: CHError.self) {
            var input = ByteBuffer(bytes: bomb), output = ByteBuffer()
            defer { #expect(output.capacity < 1_000) }
            _ = try CHCompressedFrame.read(from: &input, into: &output)
        }
        var empty = ByteBuffer(bytes: checksummed([lz4, 9, 0, 0, 0, 0, 0, 0, 0])), output = ByteBuffer()
        #expect(throws: Never.self) { try CHCompressedFrame.read(from: &empty, into: &output) }
        expectError("network_compression_method") { try read(method: CHCompressedFrame.methodZSTD, [9, 0, 0, 0, 1, 0, 0, 0]) }
    }

    private func checksummed(_ frame: [UInt8]) -> [UInt8] {
        let checksum = frame.withUnsafeBytes { CHCityHash.cityHash128($0) }
        return bytes { $0.writeInteger(checksum.0); $0.writeInteger(checksum.1); $0.writeArray(frame) }
    }

    // MARK: Packets

    @Test func settingsAreSentAsImportantText() throws {
        for (value, text) in [(5, "5"), (true, "1"), (false, "0"), (0.5, "0.5"), ("LZ4", "LZ4")] as [(any CHSettingValue, String)] {
            let format = CHFormat(revision: CHProtocol.revision, isCompressed: false)
            let query = CHQuery(id: "id", text: "SELECT 1", parameters: [], settings: ["name": value], clientName: "test", format: format)
            let packet = bytes { query.write(to: &$0) }
            let expected = bytes { $0.writeString("name"); $0.writeVarInt(1); $0.writeString(text); $0.writeString("") }
            #expect(packet.firstRange(of: expected) != nil, "\(text)")
        }
    }

    @Test func olderServersGetNoNewFields() {
        func packet(revision: Int) -> [UInt8] {
            let query = CHQuery(
                id: "id", text: "SELECT {a:String}", parameters: [CHEncodedParameter(name: "a", text: Array("it's".utf8))],
                settings: [:], clientName: "test", format: CHFormat(revision: revision, isCompressed: false)
            )
            return bytes { query.write(to: &$0) }
        }
        let end = bytes { $0.writeString("SELECT {a:String}") }
        let parameters = bytes { $0.writeString("a"); $0.writeVarInt(2); $0.writeString("'it\\'s'"); $0.writeString("") }
        let new = packet(revision: CHProtocol.revision), old = packet(revision: CHProtocol.oldestRevision)
        #expect(new.suffix(end.count + parameters.count) == end + parameters)
        #expect(old.suffix(end.count) == end)
        // The start time, the depth, no trace, three numbers about replicas and an empty secret.
        #expect(new.count - parameters.count == old.count + 8 + 1 + 1 + 3 + 1)
    }

    @Test func serverPacketsAreRead() throws {
        func read(_ code: CHResponseCode, _ body: (inout CHWireWriter) -> Void) throws -> CHResponse? {
            var buffer = ByteBuffer(bytes: bytes(body))
            let response = try buffer.consume { try CHResponse.read(code, &$0) }
            #expect(buffer.readableBytes == 0)
            return response
        }
        func hello(revision: UInt64) throws -> CHResponse? {
            try read(.hello) {
                $0.writeString("ClickHouse"); $0.writeVarInt(26); $0.writeVarInt(9); $0.writeVarInt(revision)
                $0.writeString("UTC"); $0.writeString("db1"); $0.writeVarInt(19)
            }
        }
        guard case .hello(let server) = try hello(revision: 54_480) else { Issue.record("expected hello"); return }
        #expect(server.version == "26.9.19" && server.name == "db1" && server.timeZone == "UTC")
        #expect(server.revision == CHProtocol.revision)
        expectError("too old") { try hello(revision: 54_000) }

        guard case .progress(let progress) = try read(.progress, { for n in 1...5 { $0.writeVarInt(UInt64(n)) } }) else {
            Issue.record("expected progress"); return
        }
        #expect(progress.totalRowsToRead == 3 && progress.writtenBytes == 5)

        let exception = try read(.exception) {
            for (code, message) in [(60 as Int32, "outer"), (81, "middle"), (99, "inner")] {
                $0.writeInteger(code); $0.writeString("DB::Exception"); $0.writeString(message); $0.writeString("")
                $0.writeInteger(UInt8(code == 99 ? 0 : 1))
            }
        }
        guard case .exception(let error) = exception else { Issue.record("expected an exception"); return }
        #expect(error.code == 60 && error.causes.map(\.code) == [81, 99] && error.description.contains("caused by"))
    }
}
