import NIOCore

final class CHMessageDecoder: ByteToMessageDecoder {
    typealias InboundOut = CHResponse

    private struct PendingBlock {
        let code: CHResponseCode
        let isCompressed: Bool
        var parser: CHBlockParser
        // Decompressed bytes not yet consumed by `parser`.
        var data = ByteBuffer()

        mutating func parse(_ buffer: inout ByteBuffer) throws -> CHBlock? {
            guard isCompressed else { return try parser.parse(&buffer) }
            data.discardReadBytes()
            while try CHCompressedFrame.read(from: &buffer, into: &data) {
                if let block = try parser.parse(&data) {
                    guard data.readableBytes == 0 else {
                        throw CHError.malformedData("Unexpected data after a compressed block")
                    }
                    return block
                }
            }
            return nil
        }
    }

    private let isCompressed: Bool
    /// Known from the greeting, which comes before any block.
    private var revision = CHProtocol.revision
    private var pending: PendingBlock?

    init(isCompressed: Bool) {
        self.isCompressed = isCompressed
    }

    func decode(context: ChannelHandlerContext, buffer: inout ByteBuffer) throws -> DecodingState {
        if pending != nil {
            guard let block = try pending!.parse(&buffer) else { return .needMoreData }
            finish(block, context: context)
            return .continue
        }
        do {
            let response: CHResponse? = try buffer.consume { reader in
                let number = try reader.readVarInt()
                guard let code = CHResponseCode(rawValue: number) else {
                    throw CHError.malformedData("Unknown packet: \(number)")
                }
                guard [.data, .totals, .extremes, .log, .counters].contains(code) else { return try CHResponse.read(code, &reader) }
                _ = try reader.readString() // table name, empty outside of distributed queries
                // Logs and counters are never compressed at this protocol revision.
                let isPlain = !isCompressed || code == .log || code == .counters
                pending = PendingBlock(code: code, isCompressed: !isPlain, parser: CHBlockParser(revision: revision))
                return nil
            }
            if case .hello(let server) = response { revision = server.revision }
            if let response { context.fireChannelRead(wrapInboundOut(response)) }
            return .continue
        } catch is CHIncompleteData {
            return .needMoreData
        }
    }

    private func finish(_ block: CHBlock, context: ChannelHandlerContext) {
        let code = pending!.code
        pending = nil
        switch code {
        case .totals: context.fireChannelRead(wrapInboundOut(.totals(block)))
        case .extremes: context.fireChannelRead(wrapInboundOut(.extremes(block)))
        // The log is sent when send_logs_level is set, the counters of ProfileEvents always.
        case .log, .counters: break
        default: context.fireChannelRead(wrapInboundOut(.data(block)))
        }
    }
}

final class CHMessageEncoder: MessageToByteEncoder {
    typealias OutboundIn = CHRequest

    func encode(data: CHRequest, out: inout ByteBuffer) throws {
        try data.write(to: &out)
    }
}

final class CHResponseHandler: ChannelInboundHandler {
    typealias InboundIn = CHResponse

    let queue: CHResponseQueue

    init(queue: CHResponseQueue) {
        self.queue = queue
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        queue.push(unwrapInboundIn(data))
    }

    func errorCaught(context: ChannelHandlerContext, error: any Error) {
        queue.finish(throwing: error)
        context.close(promise: nil)
    }

    func channelInactive(context: ChannelHandlerContext) {
        queue.finish()
    }
}
