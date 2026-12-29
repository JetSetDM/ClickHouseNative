import CClickHouseLZ4
import NIOCore

/// ClickHouse compressed frame: 16-byte CityHash128 checksum, 9-byte header (method, compressed size, raw size), and payload.
/// A single block can span multiple frames.
enum CHCompressedFrame {
    // 1 MiB, matching ClickHouse's default compressed block size.
    static let maxPayloadSize = 1 << 20
    // ClickHouse refuses larger frames as well.
    private static let maxFrameSize = 1 << 30

    private static let checksumLength = 16
    private static let headerLength = 9
    private static let prefixLength = checksumLength + headerLength

    static let methodNone: UInt8 = 0x02
    static let methodLZ4: UInt8 = 0x82
    static let methodZSTD: UInt8 = 0x90

    /// Decompresses one frame from `input` into `output`.
    /// Returns false without modifying either buffer if the frame is incomplete.
    static func read(from input: inout ByteBuffer, into output: inout ByteBuffer) throws -> Bool {
        let consumed = try input.withUnsafeReadableBytes { try decompressFrame($0, into: &output) }
        guard let consumed else { return false }
        input.moveReaderIndex(forwardBy: consumed)
        return true
    }

    /// Compresses all readable bytes of `input` and appends them to `output`.
    static func write(_ input: ByteBuffer, to output: inout ByteBuffer) throws {
        try input.withUnsafeReadableBytes { bytes in
            for start in stride(from: 0, to: bytes.count, by: maxPayloadSize) {
                let payload = UnsafeRawBufferPointer(rebasing: bytes[start..<min(start + maxPayloadSize, bytes.count)])
                try writeFrame(payload, to: &output)
            }
        }
    }

    private static func writeFrame(_ payload: UnsafeRawBufferPointer, to output: inout ByteBuffer) throws {
        let bound = Int(chn_lz4_bound(Int32(payload.count)))
        try output.writeWithUnsafeMutableBytes(minimumWritableBytes: prefixLength + bound) { target in
            let compressed = chn_lz4_compress(
                payload.baseAddress, target.baseAddress! + prefixLength, Int32(payload.count), Int32(bound)
            )
            guard compressed > 0 else { throw CHError.invalidValue("LZ4 compression failed") }
            let frameLength = prefixLength + Int(compressed)
            target[checksumLength] = methodLZ4
            target.storeBytes(of: UInt32(headerLength + Int(compressed)).littleEndian, toByteOffset: checksumLength + 1, as: UInt32.self)
            target.storeBytes(of: UInt32(payload.count).littleEndian, toByteOffset: checksumLength + 5, as: UInt32.self)
            let checksum = CHCityHash.cityHash128(UnsafeRawBufferPointer(rebasing: target[checksumLength..<frameLength]))
            target.storeBytes(of: checksum.0.littleEndian, as: UInt64.self)
            target.storeBytes(of: checksum.1.littleEndian, toByteOffset: 8, as: UInt64.self)
            return frameLength
        }
    }

    // Returns the frame length, or nil if the frame is incomplete.
    private static func decompressFrame(_ bytes: UnsafeRawBufferPointer, into output: inout ByteBuffer) throws -> Int? {
        guard bytes.count >= prefixLength else { return nil }
        func size(at offset: Int) -> Int {
            Int(Int32(littleEndian: bytes.loadUnaligned(fromByteOffset: offset, as: Int32.self)))
        }
        let method = bytes[checksumLength]
        let compressedSize = size(at: checksumLength + 1)
        let originalSize = size(at: checksumLength + 5)
        guard (headerLength...maxFrameSize).contains(compressedSize) else {
            throw CHError.malformedData("Invalid compressed size: \(compressedSize)")
        }
        guard (0...maxFrameSize).contains(originalSize) else {
            throw CHError.malformedData("Invalid decompressed size: \(originalSize)")
        }
        // Fail fast on unsupported methods before waiting for the rest of the frame.
        switch method {
        case methodNone, methodLZ4:
            break
        case methodZSTD:
            throw CHError.unsupported("The server sent ZSTD data, only LZ4 is supported; set network_compression_method to LZ4")
        default:
            throw CHError.unsupported("Unknown compression method: \(method)")
        }
        let frameLength = checksumLength + compressedSize
        guard bytes.count >= frameLength else { return nil }

        let checksum = CHCityHash.cityHash128(UnsafeRawBufferPointer(rebasing: bytes[checksumLength..<frameLength]))
        guard checksum.0 == UInt64(littleEndian: bytes.loadUnaligned(fromByteOffset: 0, as: UInt64.self)),
              checksum.1 == UInt64(littleEndian: bytes.loadUnaligned(fromByteOffset: 8, as: UInt64.self)) else {
            throw CHError.malformedData("Checksum of a compressed frame does not match, the data was corrupted")
        }

        let payload = UnsafeRawBufferPointer(rebasing: bytes[prefixLength..<frameLength])
        // LZ4 cannot shrink data more than 255 times. Checked before memory for the result is allocated.
        guard method == methodNone || originalSize <= payload.count * 255 else {
            throw CHError.malformedData("Invalid decompressed size: \(originalSize)")
        }
        if originalSize == 0 { return frameLength }
        if method == methodNone {
            guard payload.count == originalSize else {
                throw CHError.malformedData("Uncompressed frame size mismatch: \(payload.count) vs \(originalSize)")
            }
            output.writeBytes(payload)
        } else {
            try output.writeWithUnsafeMutableBytes(minimumWritableBytes: originalSize) { target in
                let written = chn_lz4_decompress(
                    payload.baseAddress, target.baseAddress, Int32(payload.count), Int32(originalSize)
                )
                guard Int(written) == originalSize else { throw CHError.malformedData("LZ4 decompression failed") }
                return originalSize
            }
        }
        return frameLength
    }
}
