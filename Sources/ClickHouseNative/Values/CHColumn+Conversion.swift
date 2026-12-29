import Foundation

extension CHColumn {
    /// The same values as another type, for copying a block into a table with a slightly different schema.
    /// Throws if a value would change its meaning or lose something.
    func converted(to target: CHType) throws -> CHColumn {
        do {
            return CHColumn(name: name, type: target, storage: try Self.convert(storage, type, to: target))
        } catch CHError.invalidValue(let reason) {
            throw CHError.invalidValue("Column \(name): \(reason)")
        }
    }

    private static func convert(_ storage: CHStorage, _ source: CHType, to target: CHType) throws -> CHStorage {
        if source == target { return storage }
        if storage.count == 0 { return target.emptyStorage() }
        switch (source, target) {
        case (.lowCardinality(let type), _):
            guard case .dictionary(let indexes, let keys, let isNullable) = storage else { throw impossible(source, target) }
            let values = keys.gather(indexes.map { Int($0) })
            let plain: CHStorage = isNullable ? .nullable(nulls: indexes.map { $0 == 0 ? 1 : 0 }, values) : values
            return try convert(plain, type, to: target)
        case (_, .lowCardinality(let type)):
            return try convert(storage, source, to: type).dictionaryEncoded()

        case (.nullable(let type), .nullable(let targetType)):
            guard case .nullable(let nulls, let values) = storage else { throw impossible(source, target) }
            // Placeholders under NULL may not convert, so take them out and put new ones in.
            let present = nulls.indices.filter { nulls[$0] == 0 }
            let converted = try convert(values.gather(present), type, to: targetType)
            return .nullable(nulls: nulls, converted.spread(over: nulls, type: targetType))
        case (.nullable(let type), _):
            guard case .nullable(let nulls, let values) = storage else { throw impossible(source, target) }
            if let row = nulls.firstIndex(where: { $0 != 0 }) {
                throw CHError.invalidValue("NULL at row \(row), but the column type \(target) is not Nullable")
            }
            return try convert(values, type, to: target)
        case (_, .nullable(let type)):
            return .nullable(nulls: [UInt8](repeating: 0, count: storage.count), try convert(storage, source, to: type))

        case (.array(let type), .array(let targetType)):
            guard case .array(let ends, let values) = storage else { throw impossible(source, target) }
            return .array(ends: ends, try convert(values, type, to: targetType))
        case (.map(let key, let value), .map(let targetKey, let targetValue)):
            guard case .map(let ends, let keys, let values) = storage else { throw impossible(source, target) }
            return .map(ends: ends, keys: try convert(keys, key, to: targetKey), values: try convert(values, value, to: targetValue))
        case (.tuple(let types), .tuple(let targets)):
            guard case .tuple(let count, let elements) = storage, let order = order(of: targets, in: types) else {
                throw impossible(source, target)
            }
            return .tuple(count: count, try zip(order, targets).map { try convert(elements[$0], types[$0].type, to: $1.type) })

        default:
            return try convertScalars(CHColumn(type: source, storage: storage), to: target)
        }
    }

    /// Where the elements of a Tuple come from. Like in ClickHouse names decide if both sides have them, otherwise the
    /// position does. Returns nil if the tuples do not have the same elements.
    private static func order(of targets: [CHType.TupleElement], in sources: [CHType.TupleElement]) -> [Int]? {
        guard targets.count == sources.count else { return nil }
        guard targets.allSatisfy({ $0.name != nil }), sources.allSatisfy({ $0.name != nil }) else { return Array(sources.indices) }
        let order = targets.compactMap { target in sources.firstIndex { isSameName($0.name!, target.name!) } }
        return Set(order).count == targets.count ? order : nil
    }

    private static func convertScalars(_ column: CHColumn, to target: CHType) throws -> CHStorage {
        let source = column.type
        func rebuild<T: CHValue>(as _: T.Type) throws -> CHStorage { try T.build(target, try column.values(as: T.self)).storage }

        switch (source, target) {
        case (.bool, _) where target.isInteger: return try rebuild(as: UInt8.self)
        case (_, .bool) where source.isInteger, (_, .float32) where source.isInteger, (_, .float64) where source.isInteger:
            return try rebuild(as: Int128.self)
        case (.uint256, _) where target.isInteger, (.uint128, _) where target.isInteger: return try rebuild(as: CHUInt256.self)
        case (_, _) where source.isInteger && target.isInteger: return try rebuild(as: CHInt256.self)

        case (.float32, .float64): return try rebuild(as: Double.self)
        case (.float64, .float32):
            let values = try column.values(as: Double.self)
            return .float32(try values.map { value in
                guard value.isNaN || Double(Float(value)) == value else { throw loses(value, source, target) }
                return Float(value)
            })

        case (_, .decimal(_, let scale)) where source.isInteger || source.isDecimal:
            let values = try column.values(as: CHDecimal.self)
            for value in values where value.scale > scale {
                guard let shorter = value.rescaled(to: scale), CHDecimal(shorter, validScale: scale) == value else {
                    throw loses(value, source, target)
                }
            }
            return try CHDecimal.build(target, values).storage

        // Labels are what an Enum means; the numbers behind them may differ between tables.
        case (.enum8, .enum8), (.enum8, .enum16), (.enum16, .enum8), (.enum16, .enum16), (.enum8, .string), (.enum16, .string),
             (.string, .enum8), (.string, .enum16), (.uuid, .string), (.string, .uuid), (.ipv4, .string), (.string, .ipv4),
             (.ipv6, .string), (.string, .ipv6), (.json, .string), (.string, .json), (.json, .json):
            return try rebuild(as: String.self)
        case (.string, .fixedString): return try rebuild(as: Data.self)
        case (.fixedString, .fixedString), (.fixedString, .string):
            // Zero bytes at the end are padding.
            let values = try column.values(as: Data.self).map { $0.prefix(($0.lastIndex { $0 != 0 } ?? -1) + 1) }
            return try Data.build(target, values).storage

        case (_, _) where source.tickLength != nil && target.tickLength != nil:
            let ratio = (source.tickLength!, target.tickLength!)
            return try Int128.build(target, try column.values(as: Int64.self).map { value in
                // In nanoseconds, where every unit is a whole number.
                let (result, rest) = (Int128(value) * ratio.0).quotientAndRemainder(dividingBy: ratio.1)
                guard rest == 0 else { throw loses(value, source, target) }
                return result
            }).storage
        default:
            throw impossible(source, target)
        }
    }

    private static func impossible(_ source: CHType, _ target: CHType) -> CHError {
        .invalidValue("\(source) cannot be inserted as \(target)")
    }

    private static func loses(_ value: some Any, _ source: CHType, _ target: CHType) -> CHError {
        .invalidValue("\(value) of type \(source) cannot be stored exactly as \(target)")
    }
}

extension CHType {
    var isDecimal: Bool {
        if case .decimal = self { true } else { false }
    }

    /// Nanoseconds in one unit of a date type.
    fileprivate var tickLength: Int128? {
        switch self {
        case .date, .date32: return 86_400_000_000_000
        case .dateTime: return 1_000_000_000
        case .dateTime64(let scale, _): return (scale..<9).reduce(1) { result, _ in result * 10 }
        default: return nil
        }
    }
}
