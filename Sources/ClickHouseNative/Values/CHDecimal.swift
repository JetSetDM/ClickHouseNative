import Foundation

/// An exact decimal number with up to 76 digits, the value of a `Decimal` column.
///
/// Foundation's `Decimal` holds only 38 digits. Use it if that is enough; both types work for reading and inserting.
public struct CHDecimal: Sendable {
    /// The number without the decimal point: 1250 for 12.50.
    public let unscaled: CHInt256
    /// The number of digits after the decimal point.
    public let scale: Int

    /// Returns nil unless the scale is between 0 and 76.
    public init?(unscaled: CHInt256, scale: Int) {
        guard (0...76).contains(scale) else { return nil }
        self.init(unscaled, validScale: scale)
    }

    init(_ unscaled: CHInt256, validScale scale: Int) {
        self.unscaled = unscaled
        self.scale = scale
    }

    /// Returns nil if the number has more digits than fit. `Decimal.nan` gives nil too.
    public init?(_ value: Decimal) {
        guard !value.isNaN else { return nil }
        self.init(value.description)
    }

    /// The same number with another number of digits after the point. Extra digits are rounded half away from zero.
    /// Returns nil if the result does not fit.
    func rescaled(to newScale: Int) -> CHInt256? {
        var magnitude = unscaled.magnitude
        if newScale >= scale {
            for _ in scale..<newScale {
                let (value, overflow) = magnitude.multiplied(by: 10)
                guard !overflow else { return nil }
                magnitude = value
            }
        } else {
            var lastDigit: UInt64 = 0
            for _ in newScale..<scale {
                (magnitude, lastDigit) = magnitude.divided(by: 10)
            }
            if lastDigit >= 5 { magnitude = magnitude.adding(1).value }
        }
        return CHInt256(isNegative: unscaled.isNegative, magnitude: magnitude)
    }

    private var normalized: (unscaled: CHInt256, scale: Int) {
        var magnitude = unscaled.magnitude
        var scale = scale
        while scale > 0 {
            let (quotient, remainder) = magnitude.divided(by: 10)
            guard remainder == 0 else { break }
            magnitude = quotient
            scale -= 1
        }
        return (CHInt256(isNegative: unscaled.isNegative, magnitude: magnitude) ?? unscaled, scale)
    }
}

extension CHDecimal: LosslessStringConvertible, ExpressibleByIntegerLiteral {
    /// Parses text such as "-12.50". Exponents are not accepted.
    public init?(_ description: String) {
        var rest = Substring(description)
        let isNegative = rest.first == "-"
        if isNegative || rest.first == "+" { rest.removeFirst() }
        let parts = rest.split(separator: ".", maxSplits: 1, omittingEmptySubsequences: false)
        let fraction = parts.count > 1 ? parts[1] : ""
        guard fraction.utf8.count <= 76,
              let magnitude = CHUInt256(digits: parts[0] + fraction),
              let unscaled = CHInt256(isNegative: isNegative, magnitude: magnitude) else { return nil }
        self.init(unscaled, validScale: fraction.utf8.count)
    }

    public init(integerLiteral value: Int64) {
        self.init(CHInt256(integerLiteral: value), validScale: 0)
    }

    public var description: String {
        var digits = unscaled.magnitude.description
        if scale > 0 {
            if digits.utf8.count <= scale {
                digits = String(repeating: "0", count: scale + 1 - digits.utf8.count) + digits
            }
            digits.insert(".", at: digits.index(digits.endIndex, offsetBy: -scale))
        }
        return (unscaled.isNegative ? "-" : "") + digits
    }
}

extension CHDecimal: Hashable, Comparable {
    /// 1.5 and 1.50 are equal.
    public static func == (left: CHDecimal, right: CHDecimal) -> Bool {
        left.normalized == right.normalized
    }

    public func hash(into hasher: inout Hasher) {
        let (unscaled, scale) = normalized
        hasher.combine(unscaled)
        hasher.combine(scale)
    }

    public static func < (left: CHDecimal, right: CHDecimal) -> Bool {
        guard left.unscaled.isNegative == right.unscaled.isNegative else { return left.unscaled.isNegative }
        let scale = max(left.scale, right.scale)
        switch (left.rescaled(to: scale), right.rescaled(to: scale)) {
        case (let left?, let right?): return left < right
        // Only a number with the smaller scale can overflow, and then its magnitude is the larger one.
        case (nil, _): return left.unscaled.isNegative
        case (_, nil): return !right.unscaled.isNegative
        }
    }
}

extension Decimal {
    /// Returns nil if the number has more digits than `Decimal` can hold.
    public init?(exactly value: CHDecimal) {
        var magnitude = value.unscaled.magnitude
        var exponent = -value.scale
        while magnitude.high != 0 {
            let (quotient, remainder) = magnitude.divided(by: 10)
            guard remainder == 0 else { return nil }
            magnitude = quotient
            exponent += 1
        }
        let twoToThe64 = Decimal(UInt64.max) + 1
        let significand = Decimal(UInt64(magnitude.low >> 64)) * twoToThe64 + Decimal(UInt64(truncatingIfNeeded: magnitude.low))
        self.init(sign: value.unscaled.isNegative ? .minus : .plus, exponent: exponent, significand: significand)
    }
}

extension Double {
    /// The closest `Double` to the number.
    public init(_ value: CHDecimal) {
        // Both numbers are exact here, so the division rounds only once.
        if value.scale <= 22, let small = Int64(exactly: value.unscaled), small.magnitude <= 1 << 53 {
            self = Double(small) / pow(10, Double(value.scale))
        } else {
            self = Double(value.description) ?? .nan
        }
    }
}

/// Encoded as text, because the numbers of most formats cannot hold all digits.
extension CHDecimal: Codable {
    public init(from decoder: any Decoder) throws {
        self = try decodeText(decoder) { CHDecimal($0) }
    }

    public func encode(to encoder: any Encoder) throws {
        var container = encoder.singleValueContainer()
        try container.encode(description)
    }
}

extension CHInt256: Codable {
    public init(from decoder: any Decoder) throws {
        self = try decodeText(decoder) { CHInt256($0) }
    }

    public func encode(to encoder: any Encoder) throws {
        var container = encoder.singleValueContainer()
        try container.encode(description)
    }
}

extension CHUInt256: Codable {
    public init(from decoder: any Decoder) throws {
        self = try decodeText(decoder) { CHUInt256($0) }
    }

    public func encode(to encoder: any Encoder) throws {
        var container = encoder.singleValueContainer()
        try container.encode(description)
    }
}

private func decodeText<T>(_ decoder: any Decoder, _ parse: (String) -> T?) throws -> T {
    let container = try decoder.singleValueContainer()
    let text = try container.decode(String.self)
    guard let value = parse(text) else {
        throw DecodingError.dataCorruptedError(in: container, debugDescription: "\(text) is not a valid \(T.self)")
    }
    return value
}
