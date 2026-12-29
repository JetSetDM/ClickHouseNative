import Foundation

// MARK: - Integers

extension Int: CHValue {}
extension Int8: CHValue {}
extension Int16: CHValue {}
extension Int32: CHValue {}
extension Int64: CHValue {}
extension Int128: CHValue {}
extension UInt: CHValue {}
extension UInt8: CHValue {}
extension UInt16: CHValue {}
extension UInt32: CHValue {}
extension UInt64: CHValue {}
extension UInt128: CHValue {}

/// Integers read any integer column if the values fit. They also give the number behind some other types: days for
/// Date, seconds for DateTime, ticks for DateTime64 and the value of an Enum.
extension CHValue where Self: FixedWidthInteger {
    public static func value(in column: CHColumn, at row: Int) throws -> Self {
        func convert(_ value: some BinaryInteger) throws -> Self {
            guard let result = Self(exactly: value) else { throw column.doesNotFit(value, Self.self) }
            return result
        }
        guard column.type.holdsIntegers else { throw column.mismatch(Self.self) }
        switch column.storage {
        case .int8(let v): return try convert(v[row])
        case .int16(let v): return try convert(v[row])
        case .int32(let v): return try convert(v[row])
        case .int64(let v): return try convert(v[row])
        case .int128(let v): return try convert(v[row])
        case .uint8(let v): return try convert(v[row])
        case .uint16(let v): return try convert(v[row])
        case .uint32(let v): return try convert(v[row])
        case .uint64(let v): return try convert(v[row])
        case .uint128(let v): return try convert(v[row])
        case .int256(let v):
            guard let result = Self(exactly: v[row]) else { throw column.doesNotFit(v[row], Self.self) }
            return result
        case .uint256(let v):
            guard let result = Self(exactly: v[row]) else { throw column.doesNotFit(v[row], Self.self) }
            return result
        default: throw column.mismatch(Self.self)
        }
    }

    public static func values(in column: CHColumn) throws -> [Self] {
        func convert<T: FixedWidthInteger>(_ values: [T]) throws -> [Self] {
            if T.self == Self.self { return unsafeBitCast(values, to: [Self].self) }
            return try values.map { value in
                guard let result = Self(exactly: value) else { throw column.doesNotFit(value, Self.self) }
                return result
            }
        }
        guard column.type.holdsIntegers else { throw column.mismatch(Self.self) }
        switch column.storage {
        case .int8(let v): return try convert(v)
        case .int16(let v): return try convert(v)
        case .int32(let v): return try convert(v)
        case .int64(let v): return try convert(v)
        case .int128(let v): return try convert(v)
        case .uint8(let v): return try convert(v)
        case .uint16(let v): return try convert(v)
        case .uint32(let v): return try convert(v)
        case .uint64(let v): return try convert(v)
        case .uint128(let v): return try convert(v)
        default: return try (0..<column.count).map { try value(in: column, at: $0) }
        }
    }

    public static func column(of type: CHType, _ values: [Self]) throws -> CHColumn {
        func convert<T: FixedWidthInteger>(_: T.Type = T.self) throws -> [T] {
            if T.self == Self.self { return unsafeBitCast(values, to: [T].self) }
            return try values.enumerated().map { row, value in
                guard let result = T(exactly: value) else { throw cannotStore(value, type, at: row) }
                return result
            }
        }
        let storage: CHStorage
        switch type {
        case .int8: storage = .int8(try convert())
        case .int16: storage = .int16(try convert())
        case .int32, .date32: storage = .int32(try convert())
        case .int64, .dateTime64: storage = .int64(try convert())
        case .int128: storage = .int128(try convert())
        case .uint8: storage = .uint8(try convert())
        case .uint16, .date: storage = .uint16(try convert())
        case .uint32, .dateTime, .ipv4: storage = .uint32(try convert())
        case .uint64: storage = .uint64(try convert())
        case .uint128: storage = .uint128(try convert())
        case .int256:
            storage = .int256(try values.enumerated().map { row, value in
                guard let result = CHInt256(exactly: value) else { throw cannotStore(value, type, at: row) }
                return result
            })
        case .uint256:
            storage = .uint256(try values.enumerated().map { row, value in
                guard let result = CHUInt256(exactly: value) else { throw cannotStore(value, type, at: row) }
                return result
            })
        case .bool:
            storage = .uint8(try values.enumerated().map { row, value in
                guard value == 0 || value == 1 else { throw cannotStore(value, type, at: row) }
                return UInt8(value)
            })
        case .float32:
            storage = .float32(try values.enumerated().map { row, value in
                guard let result = Float(exactly: value) else { throw cannotStore(value, type, at: row) }
                return result
            })
        case .float64:
            storage = .float64(try values.enumerated().map { row, value in
                guard let result = Double(exactly: value) else { throw cannotStore(value, type, at: row) }
                return result
            })
        case .decimal:
            return try CHDecimal.column(of: type, try values.enumerated().map { row, value in
                guard let unscaled = CHInt256(exactly: value) else { throw cannotStore(value, type, at: row) }
                return CHDecimal(unscaled, validScale: 0)
            })
        case .enum8(let cases), .enum16(let cases):
            let known = Set(cases.map(\.value))
            let numbers = try convert(Int16.self)
            if let row = numbers.firstIndex(where: { !known.contains($0) }) { throw cannotStore(values[row], type, at: row) }
            if case .enum8 = type { storage = .int8(numbers.map { Int8($0) }) } else { storage = .int16(numbers) }
        default:
            throw cannotStore(type)
        }
        return CHColumn(type: type, storage: storage)
    }
}

extension CHType {
    var holdsIntegers: Bool {
        switch self {
        case .int8, .int16, .int32, .int64, .int128, .int256, .uint8, .uint16, .uint32, .uint64, .uint128, .uint256,
             .bool, .date, .date32, .dateTime, .dateTime64, .enum8, .enum16, .ipv4: return true
        default: return false
        }
    }
}

extension CHInt256: CHValue {
    public static func value(in column: CHColumn, at row: Int) throws -> Self {
        switch column.storage {
        case .int256(let v) where column.type == .int256: return v[row]
        case .uint256(let v):
            guard !(CHInt256(bits: v[row]).isNegative) else { throw column.doesNotFit(v[row], Self.self) }
            return CHInt256(bits: v[row])
        case .uint128(let v): return CHInt256(bits: CHUInt256(low: v[row], high: 0))
        default: return CHInt256(try column.uncheckedValue(at: row, as: Int128.self))
        }
    }

    public static func column(of type: CHType, _ values: [Self]) throws -> CHColumn {
        if type == .int256 { return CHColumn(type: type, storage: .int256(values)) }
        if type == .uint256 {
            if let row = values.firstIndex(where: \.isNegative) { throw cannotStore(values[row], type, at: row) }
            return CHColumn(type: type, storage: .uint256(values.map(\.bits)))
        }
        if case .decimal = type { return try CHDecimal.column(of: type, values.map { CHDecimal($0, validScale: 0) }) }
        if type == .uint128 {
            return CHColumn(type: type, storage: .uint128(try values.enumerated().map { row, value in
                guard let result = UInt128(exactly: value) else { throw cannotStore(value, type, at: row) }
                return result
            }))
        }
        return try Int128.column(of: type, try values.enumerated().map { row, value in
            guard let small = Int128(exactly: value) else { throw cannotStore(value, type, at: row) }
            return small
        })
    }
}

extension CHUInt256: CHValue {
    public static func value(in column: CHColumn, at row: Int) throws -> Self {
        switch column.storage {
        case .uint256(let v): return v[row]
        case .int256(let v) where column.type == .int256:
            guard !v[row].isNegative else { throw column.doesNotFit(v[row], Self.self) }
            return v[row].bits
        default: return CHUInt256(low: try column.uncheckedValue(at: row, as: UInt128.self), high: 0)
        }
    }

    public static func column(of type: CHType, _ values: [Self]) throws -> CHColumn {
        if type == .uint256 { return CHColumn(type: type, storage: .uint256(values)) }
        if type == .int256 {
            if let row = values.firstIndex(where: { CHInt256(bits: $0).isNegative }) { throw cannotStore(values[row], type, at: row) }
            return CHColumn(type: type, storage: .int256(values.map { CHInt256(bits: $0) }))
        }
        if case .decimal = type {
            return try CHInt256.column(of: type, try values.enumerated().map { row, value in
                guard !CHInt256(bits: value).isNegative else { throw cannotStore(value, type, at: row) }
                return CHInt256(bits: value)
            })
        }
        return try UInt128.column(of: type, try values.enumerated().map { row, value in
            guard let small = UInt128(exactly: value) else { throw cannotStore(value, type, at: row) }
            return small
        })
    }
}

extension Bool: CHValue {
    public static func value(in column: CHColumn, at row: Int) throws -> Bool {
        guard column.type == .bool || column.type == .uint8, case .uint8(let v) = column.storage else {
            throw column.mismatch(Self.self)
        }
        guard column.type == .bool || v[row] <= 1 else { throw column.doesNotFit(v[row], Self.self) }
        return v[row] != 0
    }

    public static func column(of type: CHType, _ values: [Bool]) throws -> CHColumn {
        guard type == .bool || type == .uint8 else { throw cannotStore(type) }
        return CHColumn(type: type, storage: .uint8(values.map { $0 ? 1 : 0 }))
    }
}

// MARK: - Floating point

extension Double: CHValue {
    /// Integers and decimals are converted to the closest `Double`.
    public static func value(in column: CHColumn, at row: Int) throws -> Double {
        switch column.storage {
        case .float64(let v): return v[row]
        case .float32(let v): return Double(v[row])
        default:
            if case .decimal = column.type { return Double(try column.uncheckedValue(at: row, as: CHDecimal.self)) }
            guard column.type.isInteger else { throw column.mismatch(Self.self) }
            if case .int256(let v) = column.storage { return Double(v[row].description) ?? .nan }
            if case .uint256(let v) = column.storage { return Double(v[row].description) ?? .nan }
            if case .uint128(let v) = column.storage { return Double(v[row]) }
            return Double(try column.uncheckedValue(at: row, as: Int128.self))
        }
    }

    public static func values(in column: CHColumn) throws -> [Double] {
        if case .float64(let v) = column.storage { return v }
        return try (0..<column.count).map { try value(in: column, at: $0) }
    }

    public static func column(of type: CHType, _ values: [Double]) throws -> CHColumn {
        switch type {
        case .float64: return CHColumn(type: type, storage: .float64(values))
        case .float32:
            return CHColumn(type: type, storage: .float32(try values.enumerated().map { row, value in
                guard let result = Float(rounding: value) else { throw cannotStore(value, type, at: row) }
                return result
            }))
        default: throw cannotStore(type)
        }
    }
}

extension Float: CHValue {
    public static func value(in column: CHColumn, at row: Int) throws -> Float {
        if case .float32(let v) = column.storage { return v[row] }
        let value = try column.uncheckedValue(at: row, as: Double.self)
        guard let result = Float(rounding: value) else { throw column.doesNotFit(value, Self.self) }
        return result
    }

    public static func values(in column: CHColumn) throws -> [Float] {
        if case .float32(let v) = column.storage { return v }
        return try (0..<column.count).map { try value(in: column, at: $0) }
    }

    public static func column(of type: CHType, _ values: [Float]) throws -> CHColumn {
        if type == .float32 { return CHColumn(type: type, storage: .float32(values)) }
        return try Double.column(of: type, values.map { Double($0) })
    }
}

extension Float {
    /// The closest `Float`, or nil if nothing would be left of the number: it is too large or too close to zero.
    fileprivate init?(rounding value: Double) {
        self.init(value)
        guard isFinite == value.isFinite, isZero == value.isZero else { return nil }
    }
}

extension CHType {
    var isInteger: Bool {
        switch self {
        case .int8, .int16, .int32, .int64, .int128, .int256, .uint8, .uint16, .uint32, .uint64, .uint128, .uint256: return true
        default: return false
        }
    }
}

// MARK: - Decimals

extension CHDecimal: CHValue {
    public static func value(in column: CHColumn, at row: Int) throws -> CHDecimal {
        guard case .decimal(_, let scale) = column.type else {
            guard column.type.isInteger else { throw column.mismatch(Self.self) }
            return CHDecimal(try column.uncheckedValue(at: row, as: CHInt256.self), validScale: 0)
        }
        switch column.storage {
        case .int32(let v): return CHDecimal(CHInt256(Int128(v[row])), validScale: scale)
        case .int64(let v): return CHDecimal(CHInt256(Int128(v[row])), validScale: scale)
        case .int128(let v): return CHDecimal(CHInt256(v[row]), validScale: scale)
        case .int256(let v): return CHDecimal(v[row], validScale: scale)
        default: throw column.mismatch(Self.self)
        }
    }

    /// Digits beyond the scale of the column are rounded half away from zero.
    public static func column(of type: CHType, _ values: [CHDecimal]) throws -> CHColumn {
        guard case .decimal(let precision, let scale) = type else { throw cannotStore(type) }
        var limit = CHUInt256(low: 1, high: 0)
        for _ in 0..<precision { limit = limit.multiplied(by: 10).value }
        let unscaled = try values.enumerated().map { row, value in
            guard let result = value.rescaled(to: scale), result.magnitude < limit else { throw cannotStore(value, type, at: row) }
            return result
        }
        // The check against the precision guarantees that the numbers fit.
        switch precision {
        case ...9: return CHColumn(type: type, storage: .int32(unscaled.map { Int32(truncatingIfNeeded: $0.bits.low) }))
        case ...18: return CHColumn(type: type, storage: .int64(unscaled.map { Int64(truncatingIfNeeded: $0.bits.low) }))
        case ...38: return CHColumn(type: type, storage: .int128(unscaled.map { Int128(truncatingIfNeeded: $0.bits.low) }))
        default: return CHColumn(type: type, storage: .int256(unscaled))
        }
    }
}

extension Decimal: CHValue {
    /// Throws if the number has more digits than `Decimal` holds. Read such a column as `CHDecimal`.
    public static func value(in column: CHColumn, at row: Int) throws -> Decimal {
        let exact = try column.uncheckedValue(at: row, as: CHDecimal.self)
        guard let value = Decimal(exactly: exact) else { throw column.doesNotFit(exact, Self.self) }
        return value
    }

    public static func column(of type: CHType, _ values: [Decimal]) throws -> CHColumn {
        try CHDecimal.column(of: type, try values.enumerated().map { row, value in
            guard let exact = CHDecimal(value) else { throw cannotStore(value, type, at: row) }
            return exact
        })
    }
}
