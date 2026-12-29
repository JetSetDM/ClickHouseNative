import Foundation
import Logging
import NIOCore
import Testing
@testable import ClickHouseNative

func bytes(_ body: (inout CHWireWriter) throws -> Void) rethrows -> [UInt8] {
    var writer = CHWireWriter()
    try body(&writer)
    return Array(writer.buffer.readableBytesView)
}

/// Encodes a block and parses it again, checking that nothing is left over.
func roundtrip(_ columns: [CHColumn]) throws -> CHBlock {
    var buffer = ByteBuffer(bytes: try bytes { try CHBlock(columns).write(to: &$0, revision: CHProtocol.revision) } + [42])
    var parser = CHBlockParser(revision: CHProtocol.revision)
    guard let block = try parser.parse(&buffer), Array(buffer.readableBytesView) == [42] else {
        throw CHError.malformedData("The block was not read to its end")
    }
    return block
}

func roundtrip<T: CHValue>(_ type: String, _ values: [T]) throws -> CHColumn {
    try roundtrip([CHColumn("c", CHType(parsing: type), values)]).columns[0]
}

/// Expects an error whose description contains all the texts.
func expectError(
    _ texts: String...,
    sourceLocation: SourceLocation = #_sourceLocation,
    _ body: () throws -> some Any
) {
    do {
        _ = try body()
        Issue.record("expected an error", sourceLocation: sourceLocation)
    } catch {
        for text in texts { #expect("\(error)".contains(text), sourceLocation: sourceLocation) }
    }
}

/// Expects a `CHError` that satisfies the condition.
func expectError(
    where condition: (CHError) -> Bool,
    sourceLocation: SourceLocation = #_sourceLocation,
    _ body: () async throws -> some Any
) async {
    do {
        _ = try await body()
        Issue.record("expected an error", sourceLocation: sourceLocation)
    } catch let error as CHError {
        #expect(condition(error), "\(error)", sourceLocation: sourceLocation)
    } catch {
        Issue.record(error, sourceLocation: sourceLocation)
    }
}

/// Waits until something has happened, however slow the machine is.
func eventually(_ what: String, sourceLocation: SourceLocation = #_sourceLocation, _ condition: () -> Bool) async throws {
    let deadline = ContinuousClock.now + .seconds(20)
    while !condition() {
        guard .now < deadline else {
            Issue.record("still waiting: \(what)", sourceLocation: sourceLocation)
            return
        }
        try await Task.sleep(for: .milliseconds(5))
    }
}

func elapsed(_ body: () async throws -> Void) async rethrows -> Duration {
    let start = ContinuousClock.now
    try await body()
    return .now - start
}

/// Passes every line of a log on. The old method is implemented because swift-log for Swift 6.0 has no other.
struct CollectingHandler: LogHandler {
    let write: @Sendable (String) -> Void
    var logLevel = Logger.Level.trace
    var metadata: Logger.Metadata = [:]

    init(write: @escaping @Sendable (String) -> Void) {
        self.write = write
    }

    subscript(metadataKey key: String) -> Logger.Metadata.Value? {
        get { metadata[key] }
        set { metadata[key] = newValue }
    }

    func log(
        level: Logger.Level, message: Logger.Message, metadata: Logger.Metadata?, source: String, file: String, function: String, line: UInt
    ) {
        write("\(level) \(message) \(self.metadata.merging(metadata ?? [:]) { $1 })")
    }
}

extension CHError {
    var server: CHServerError? {
        if case .server(let error) = self { error } else { nil }
    }

    var isTimeout: Bool {
        if case .timeout = self { true } else { false }
    }

    var isUnavailable: Bool {
        if case .unavailable = self { true } else { false }
    }

    var isClientClosed: Bool {
        if case .clientClosed = self { true } else { false }
    }
}
