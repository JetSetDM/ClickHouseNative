/// Reads the primitive encodings of the native protocol from memory.
/// Only valid while the memory is, so it never leaves the closure that provides the bytes.
struct CHWireReader {
    let bytes: UnsafeRawBufferPointer
    private(set) var position = 0

    init(_ bytes: UnsafeRawBufferPointer) {
        self.bytes = bytes
    }

    var remaining: Int { bytes.count - position }

    mutating func skip(_ count: Int) throws {
        guard count >= 0, count <= remaining else { throw CHIncompleteData() }
        position += count
    }

    mutating func readInteger<T: FixedWidthInteger & BitwiseCopyable>(_: T.Type = T.self) throws -> T {
        let start = position
        try skip(MemoryLayout<T>.size)
        return T(littleEndian: bytes.loadUnaligned(fromByteOffset: start, as: T.self))
    }

    mutating func readVarInt() throws -> UInt64 {
        guard let (value, next) = try Self.varInt(in: bytes, at: position) else { throw CHIncompleteData() }
        position = next
        return value
    }

    /// Decodes the VarInt at `start`. Returns nil if it is not complete.
    static func varInt(in bytes: UnsafeRawBufferPointer, at start: Int) throws(CHError) -> (value: UInt64, next: Int)? {
        var result: UInt64 = 0
        var position = start
        for shift in stride(from: UInt64(0), to: 64, by: 7) {
            guard position < bytes.count else { return nil }
            let byte = bytes[position]
            position += 1
            // The tenth byte has room for one bit only.
            guard shift < 63 || byte <= 1 else { break }
            result |= UInt64(byte & 0x7F) << shift
            if byte & 0x80 == 0 { return (result, position) }
        }
        throw .malformedData("VarInt is too long")
    }

    /// Reads a VarInt used as a length or a number of items.
    mutating func readCount() throws -> Int {
        try Self.size(try readVarInt())
    }

    mutating func readString() throws -> String {
        let count = try readCount()
        let start = position
        try skip(count)
        return String(decoding: UnsafeRawBufferPointer(rebasing: bytes[start..<(start + count)]), as: UTF8.self)
    }

    mutating func readBytes(_ count: Int) throws -> UnsafeRawBufferPointer {
        let start = position
        try skip(count)
        return UnsafeRawBufferPointer(rebasing: bytes[start..<(start + count)])
    }

    /// Copies a column of fixed-width values. ClickHouse stores them little-endian, like every platform Swift runs on.
    mutating func readArray<T: BitwiseCopyable>(_ count: Int, of _: T.Type = T.self) throws -> [T] {
        let source = try readBytes(try Self.multiply(count, MemoryLayout<T>.stride))
        // The initializer below would write into the one empty array that all threads share.
        guard count > 0 else { return [] }
        return [T](unsafeUninitializedCapacity: count) { target, initialized in
            UnsafeMutableRawBufferPointer(target).copyMemory(from: source)
            initialized = count
        }
    }

    static func size(_ value: UInt64) throws -> Int {
        guard let size = Int(exactly: value) else { throw CHError.malformedData("Size is out of range: \(value)") }
        return size
    }

    static func multiply(_ count: Int, _ size: Int) throws -> Int {
        let (result, overflow) = count.multipliedReportingOverflow(by: size)
        guard !overflow else { throw CHError.malformedData("Column is too large: \(count) values of \(size) bytes") }
        return result
    }
}
