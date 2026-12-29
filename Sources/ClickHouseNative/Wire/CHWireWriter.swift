import NIOCore

/// Writes the primitive encodings of the native protocol.
struct CHWireWriter {
    private(set) var buffer: ByteBuffer

    init(_ buffer: ByteBuffer = ByteBuffer()) {
        self.buffer = buffer
    }

    mutating func writeInteger<T: FixedWidthInteger>(_ value: T) {
        buffer.writeInteger(value, endianness: .little)
    }

    mutating func append(_ body: (inout ByteBuffer) throws -> Void) rethrows {
        try body(&buffer)
    }

    mutating func writeVarInt(_ value: UInt64) {
        var rest = value
        while rest >= 0x80 {
            buffer.writeInteger(UInt8(truncatingIfNeeded: rest) | 0x80)
            rest >>= 7
        }
        buffer.writeInteger(UInt8(rest))
    }

    mutating func writeString(_ string: String) {
        writeVarInt(UInt64(string.utf8.count))
        buffer.writeString(string)
    }

    mutating func writeString(_ bytes: [UInt8]) {
        writeVarInt(UInt64(bytes.count))
        buffer.writeBytes(bytes)
    }

    mutating func writeBytes(_ bytes: UnsafeRawBufferPointer) {
        buffer.writeBytes(bytes)
    }

    mutating func writeArray<T: BitwiseCopyable>(_ values: [T]) {
        values.withUnsafeBytes { _ = buffer.writeBytes($0) }
    }

    /// Writes strings as ClickHouse expects them: every one prefixed with its length.
    mutating func writeStrings(_ strings: CHStrings) {
        var total = strings.bytes.count
        var last = 0
        for end in strings.ends {
            total += Self.varIntLength(end - last)
            last = end
        }
        buffer.writeWithUnsafeMutableBytes(minimumWritableBytes: total) { target in
            strings.bytes.withUnsafeBytes { source in
                var written = 0
                var start = 0
                for end in strings.ends {
                    var length = end - start
                    while length >= 0x80 {
                        target[written] = UInt8(truncatingIfNeeded: length) | 0x80
                        written += 1
                        length >>= 7
                    }
                    target[written] = UInt8(length)
                    written += 1
                    UnsafeMutableRawBufferPointer(rebasing: target[written...]).copyMemory(
                        from: UnsafeRawBufferPointer(rebasing: source[start..<end])
                    )
                    written += end - start
                    start = end
                }
                return written
            }
        }
    }

    private static func varIntLength(_ value: Int) -> Int {
        max(1, (Int.bitWidth - value.leadingZeroBitCount + 6) / 7)
    }
}
