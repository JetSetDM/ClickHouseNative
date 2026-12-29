import Foundation
import NIOCore

enum CHProtocol {
    /// Native protocol revision spoken by this driver. Bumping it requires handling every change gated on newer
    /// revisions in ClickHouse's `src/Core/ProtocolDefines.h`.
    static let revision = 54_459
    /// The oldest revision that works, ClickHouse 20.1.
    static let oldestRevision = 54_429

    // Revisions that added something to the packets. Older servers must not get it.
    static let interserverSecret = 54_441
    static let openTelemetry = 54_442
    static let distributedDepth = 54_448
    static let startTime = 54_449
    static let parallelReplicas = 54_453
    static let layouts = 54_454
    static let addendum = 54_458
    static let parameters = 54_459

    static let name = "ClickHouse"
    static let version = (major: 1, minor: 0, patch: 0)
}

/// Packets of the client.
enum CHRequest: Sendable {
    case hello(CHConfig)
    /// Follows the greeting of the server.
    case addendum
    case query(CHQuery)
    case data(CHBlock, CHFormat)
    case cancel
    case ping
    /// A part of a packet from `encoded()`.
    case encodedBytes(ByteBuffer)

    private enum Code: UInt64 {
        case hello = 0, query, data, cancel, ping
    }

    func write(to output: inout ByteBuffer) throws {
        if case .encodedBytes(var bytes) = self {
            output.writeBuffer(&bytes)
            return
        }
        var writer = CHWireWriter(output)
        switch self {
        case .hello(let config):
            writer.writeVarInt(Code.hello.rawValue)
            writer.writeString("\(CHProtocol.name) \(config.clientName)")
            writer.writeVarInt(UInt64(CHProtocol.version.major))
            writer.writeVarInt(UInt64(CHProtocol.version.minor))
            writer.writeVarInt(UInt64(CHProtocol.revision))
            writer.writeString(config.database)
            writer.writeString(config.user)
            writer.writeString(config.password)
        case .addendum:
            writer.writeString("") // quota key
        case .query(let query):
            writer.writeVarInt(Code.query.rawValue)
            query.write(to: &writer)
            // The server waits for external tables; an empty block ends their list.
            try Self.writeData(.empty, query.format, to: &writer)
        case .data(let block, let format):
            try Self.writeData(block, format, to: &writer)
        case .cancel:
            writer.writeVarInt(Code.cancel.rawValue)
        case .ping:
            writer.writeVarInt(Code.ping.rawValue)
        case .encodedBytes:
            break
        }
        output = writer.buffer
    }

    private static func writeData(_ block: CHBlock, _ format: CHFormat, to writer: inout CHWireWriter) throws {
        writer.writeVarInt(Code.data.rawValue)
        writer.writeString("") // table name, used only for external tables
        guard format.isCompressed else { return block.write(to: &writer, revision: format.revision) }
        var plain = CHWireWriter()
        block.write(to: &plain, revision: format.revision)
        try writer.append { try CHCompressedFrame.write(plain.buffer, to: &$0) }
    }

    /// The packet in chunks of at most 1 MiB, so that `queryTimeout` tracks stall time rather than total upload time.
    func encoded() throws -> [ByteBuffer] {
        var rest = ByteBuffer()
        try write(to: &rest)
        var chunks: [ByteBuffer] = []
        while rest.readableBytes > 0 {
            chunks.append(rest.readSlice(length: min(rest.readableBytes, 1 << 20))!)
        }
        return chunks
    }
}

/// What both sides have agreed on for a connection.
struct CHFormat: Sendable {
    let revision: Int
    let isCompressed: Bool
}

struct CHQuery: Sendable {
    /// Makes the server reject a setting it does not know instead of ignoring it.
    private static let importantSetting: UInt64 = 1
    /// For names that are not settings of the server.
    private static let customSetting: UInt64 = 2
    /// The server runs the whole query, not only a part of it for another server.
    private static let completeStage: UInt64 = 2

    var id: String
    var text: String
    var parameters: [CHEncodedParameter]
    var settings: CHSettings
    var clientName: String
    var format: CHFormat

    func write(to writer: inout CHWireWriter) {
        writer.writeString(id)
        writeClientInfo(to: &writer)
        for (name, value) in settings {
            writer.writeString(name)
            writer.writeVarInt(Self.importantSetting)
            writer.writeString(value.settingText)
        }
        writer.writeString("")
        if format.revision >= CHProtocol.interserverSecret { writer.writeString("") }
        writer.writeVarInt(Self.completeStage)
        writer.writeVarInt(format.isCompressed ? 1 : 0)
        writer.writeString(text)
        if format.revision >= CHProtocol.parameters {
            for parameter in parameters {
                writer.writeString(parameter.name)
                writer.writeVarInt(Self.customSetting)
                writer.writeString(parameter.quotedText)
            }
            writer.writeString("")
        }
    }

    private func writeClientInfo(to writer: inout CHWireWriter) {
        writer.writeVarInt(1) // initial query, not a part of a distributed one
        writer.writeString("") // initial user
        writer.writeString("") // initial query id
        writer.writeString("0.0.0.0:0") // initial address
        if format.revision >= CHProtocol.startTime { writer.writeInteger(Int64(0)) } // the server takes its own time
        writer.writeVarInt(1) // TCP
        writer.writeString("") // OS user
        writer.writeString(ProcessInfo.processInfo.hostName)
        writer.writeString(clientName)
        writer.writeVarInt(UInt64(CHProtocol.version.major))
        writer.writeVarInt(UInt64(CHProtocol.version.minor))
        writer.writeVarInt(UInt64(CHProtocol.revision))
        writer.writeString("") // quota key
        if format.revision >= CHProtocol.distributedDepth { writer.writeVarInt(0) }
        writer.writeVarInt(UInt64(CHProtocol.version.patch))
        if format.revision >= CHProtocol.openTelemetry { writer.writeInteger(UInt8(0)) } // no trace
        if format.revision >= CHProtocol.parallelReplicas { for _ in 0..<3 { writer.writeVarInt(0) } }
    }
}

/// Packets of the server.
enum CHResponse: Sendable {
    case hello(CHServerInfo)
    case data(CHBlock)
    case totals(CHBlock)
    case extremes(CHBlock)
    case progress(CHProgress)
    case profile(CHProfile)
    case exception(CHServerError)
    case pong
    case endOfStream
}

enum CHResponseCode: UInt64 {
    case hello = 0, data, exception, progress, pong, endOfStream, profile, totals, extremes, tablesStatus, log, tableColumns
    case partIDs, readTask, counters
}

/// The server at the other end of the connection.
public struct CHServerInfo: Sendable, Hashable {
    public let name: String
    /// For example "26.9.19".
    public let version: String
    /// Older servers fail if a parameter is called like a setting, and after an unknown setting they go on waiting for the
    /// rest of the query.
    let isBefore26_9: Bool
    public let timeZone: String
    /// The newest revision that both sides know.
    let revision: Int
}

/// How much the server has processed since the previous progress event.
public struct CHProgress: Sendable, Hashable {
    public let readRows: UInt64
    public let readBytes: UInt64
    /// An estimate of the rows still to be added to the total; add these up like the other numbers.
    public let totalRowsToRead: UInt64
    public let writtenRows: UInt64
    public let writtenBytes: UInt64
}

/// Statistics of a finished query.
public struct CHProfile: Sendable, Hashable {
    public let rows: UInt64
    public let blocks: UInt64
    public let bytes: UInt64
    public let appliedLimit: Bool
    /// How many rows there would be without LIMIT, if the server knows.
    public let rowsBeforeLimit: UInt64?
}

extension CHResponse {
    /// Reads a packet that carries no block.
    static func read(_ code: CHResponseCode, _ reader: inout CHWireReader) throws -> CHResponse? {
        switch code {
        case .hello: return .hello(try CHServerInfo(reading: &reader))
        case .pong: return .pong
        case .endOfStream: return .endOfStream
        case .exception: return .exception(try readException(&reader))
        case .progress:
            return .progress(CHProgress(
                readRows: try reader.readVarInt(),
                readBytes: try reader.readVarInt(),
                totalRowsToRead: try reader.readVarInt(),
                writtenRows: try reader.readVarInt(),
                writtenBytes: try reader.readVarInt()
            ))
        case .profile:
            let (rows, blocks, bytes) = (try reader.readVarInt(), try reader.readVarInt(), try reader.readVarInt())
            let appliedLimit = try reader.readVarInt() != 0
            let rowsBeforeLimit = try reader.readVarInt()
            let isKnown = try reader.readVarInt() != 0
            return .profile(CHProfile(
                rows: rows, blocks: blocks, bytes: bytes, appliedLimit: appliedLimit,
                rowsBeforeLimit: isKnown ? rowsBeforeLimit : nil
            ))
        case .tableColumns:
            // Column defaults, sent before the sample block of an INSERT.
            _ = try reader.readString()
            _ = try reader.readString()
            return nil
        case .data, .totals, .extremes, .log, .counters, .tablesStatus, .partIDs, .readTask:
            throw CHError.unsupported("Unexpected packet: \(code)")
        }
    }

    private static func readException(_ reader: inout CHWireReader) throws -> CHServerError {
        var errors: [(code: Int32, name: String, message: String, stackTrace: String)] = []
        var hasMore = true
        while hasMore {
            errors.append((try reader.readInteger(), try reader.readString(), try reader.readString(), try reader.readString()))
            hasMore = try reader.readInteger(UInt8.self) != 0
        }
        let all = errors.map {
            CHServerError(code: Int($0.code), name: $0.name, message: $0.message, stackTrace: $0.stackTrace, causes: [])
        }
        return CHServerError(
            code: all[0].code, name: all[0].name, message: all[0].message, stackTrace: all[0].stackTrace, causes: Array(all.dropFirst())
        )
    }
}

extension CHServerInfo {
    init(reading reader: inout CHWireReader) throws {
        _ = try reader.readString() // product name, always "ClickHouse"
        let (major, minor) = (try reader.readVarInt(), try reader.readVarInt())
        revision = min(try reader.readCount(), CHProtocol.revision)
        guard revision >= CHProtocol.oldestRevision else {
            throw CHError.unsupported("ClickHouse \(major).\(minor) is too old, 20.1 or newer is required")
        }
        isBefore26_9 = (major, minor) < (26, 9)
        timeZone = try reader.readString()
        name = try reader.readString()
        version = "\(major).\(minor).\(try reader.readVarInt())"
    }
}
