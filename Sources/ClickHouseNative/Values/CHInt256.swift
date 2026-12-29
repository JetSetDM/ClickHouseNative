/// An unsigned 256-bit integer, the value of a `UInt256` column.
///
/// It stores, compares, prints and parses numbers. For arithmetic convert it to `UInt128` or another integer type.
public struct CHUInt256: Hashable, Sendable, BitwiseCopyable {
    // The order matters: together they are the 32 little-endian bytes ClickHouse sends.
    var low: UInt128
    var high: UInt128

    init(low: UInt128, high: UInt128) {
        self.low = low
        self.high = high
    }

    public init?<T: BinaryInteger>(exactly value: T) {
        guard let low = UInt128(exactly: value) else { return nil }
        self.init(low: low, high: 0)
    }

    public static let max = CHUInt256(low: .max, high: .max)
    static let zero = CHUInt256(low: 0, high: 0)

    func multiplied(by factor: UInt64) -> (value: CHUInt256, overflow: Bool) {
        let lower = low.multipliedFullWidth(by: UInt128(factor))
        let (upper, overflow1) = high.multipliedReportingOverflow(by: UInt128(factor))
        let (sum, overflow2) = upper.addingReportingOverflow(lower.high)
        return (CHUInt256(low: UInt128(lower.low), high: sum), overflow1 || overflow2)
    }

    func adding(_ other: UInt64) -> (value: CHUInt256, overflow: Bool) {
        let (lower, carry) = low.addingReportingOverflow(UInt128(other))
        let (upper, overflow) = high.addingReportingOverflow(carry ? 1 : 0)
        return (CHUInt256(low: lower, high: upper), overflow)
    }

    func divided(by divisor: UInt64) -> (quotient: CHUInt256, remainder: UInt64) {
        let divisor = UInt128(divisor)
        var rest: UInt128 = 0
        func divide(_ part: UInt128) -> UInt128 {
            let upper = rest << 64 | part >> 64
            let first = upper.quotientAndRemainder(dividingBy: divisor)
            let lower = first.remainder << 64 | part & UInt128(UInt64.max)
            let second = lower.quotientAndRemainder(dividingBy: divisor)
            rest = second.remainder
            return first.quotient << 64 | second.quotient
        }
        let upper = divide(high)
        let lower = divide(low)
        return (CHUInt256(low: lower, high: upper), UInt64(rest))
    }

    var twosComplement: CHUInt256 {
        let (lower, carry) = (~low).addingReportingOverflow(1)
        return CHUInt256(low: lower, high: ~high &+ (carry ? 1 : 0))
    }

    /// Parses decimal digits only.
    init?(digits: some StringProtocol) {
        guard !digits.isEmpty else { return nil }
        var result = CHUInt256.zero
        for byte in digits.utf8 {
            guard (UInt8(ascii: "0")...UInt8(ascii: "9")).contains(byte) else { return nil }
            let scaled = result.multiplied(by: 10)
            let sum = scaled.value.adding(UInt64(byte - UInt8(ascii: "0")))
            guard !scaled.overflow, !sum.overflow else { return nil }
            result = sum.value
        }
        self = result
    }
}

extension CHUInt256: Comparable, LosslessStringConvertible, ExpressibleByIntegerLiteral {
    public static func < (left: CHUInt256, right: CHUInt256) -> Bool {
        (left.high, left.low) < (right.high, right.low)
    }

    public init?(_ description: String) {
        self.init(digits: description)
    }

    public init(integerLiteral value: UInt64) {
        self.init(low: UInt128(value), high: 0)
    }

    public var description: String {
        guard high != 0 else { return low.description }
        // Nineteen digits at a time is the most that fits UInt64.
        let (quotient, remainder) = divided(by: 10_000_000_000_000_000_000)
        let tail = String(remainder)
        return quotient.description + String(repeating: "0", count: 19 - tail.count) + tail
    }
}

/// A signed 256-bit integer, the value of an `Int256` column.
///
/// It stores, compares, prints and parses numbers. For arithmetic convert it to `Int128` or another integer type.
public struct CHInt256: Hashable, Sendable, BitwiseCopyable {
    var bits: CHUInt256

    init(bits: CHUInt256) {
        self.bits = bits
    }

    /// Returns nil if the number needs more than 256 bits with its sign.
    init?(isNegative: Bool, magnitude: CHUInt256) {
        bits = isNegative ? magnitude.twosComplement : magnitude
        guard self.isNegative == isNegative || magnitude == .zero else { return nil }
    }

    public init?<T: BinaryInteger>(exactly value: T) {
        if let small = Int128(exactly: value) {
            self.init(small)
        } else if let large = UInt128(exactly: value) {
            self.init(bits: CHUInt256(low: large, high: 0))
        } else {
            return nil
        }
    }

    init(_ value: Int128) {
        bits = CHUInt256(low: UInt128(bitPattern: value), high: value < 0 ? .max : 0)
    }

    public static let min = CHInt256(bits: CHUInt256(low: 0, high: 1 << 127))
    public static let max = CHInt256(bits: CHUInt256(low: .max, high: .max >> 1))

    public var isNegative: Bool { bits.high >> 127 == 1 }
    public var magnitude: CHUInt256 { isNegative ? bits.twosComplement : bits }

    var asInt128: Int128? {
        let value = Int128(bitPattern: bits.low)
        return bits.high == (value < 0 ? .max : 0) ? value : nil
    }
}

extension CHInt256: Comparable, LosslessStringConvertible, ExpressibleByIntegerLiteral {
    public static func < (left: CHInt256, right: CHInt256) -> Bool {
        (Int128(bitPattern: left.bits.high), left.bits.low) < (Int128(bitPattern: right.bits.high), right.bits.low)
    }

    public init?(_ description: String) {
        let isNegative = description.first == "-"
        guard let magnitude = CHUInt256(digits: isNegative ? description.dropFirst() : description[...]) else { return nil }
        self.init(isNegative: isNegative, magnitude: magnitude)
    }

    public init(integerLiteral value: Int64) {
        self.init(Int128(value))
    }

    public var description: String {
        (isNegative ? "-" : "") + magnitude.description
    }
}

extension BinaryInteger {
    /// Returns nil if the value does not fit.
    public init?(exactly value: CHUInt256) {
        guard value.high == 0 else { return nil }
        self.init(exactly: value.low)
    }

    /// Returns nil if the value does not fit.
    public init?(exactly value: CHInt256) {
        if let small = value.asInt128 {
            self.init(exactly: small)
        } else if !value.isNegative {
            self.init(exactly: value.bits)
        } else {
            return nil
        }
    }
}
