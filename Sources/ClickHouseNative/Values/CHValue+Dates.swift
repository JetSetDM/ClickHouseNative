import Foundation

/// Date, Date32, DateTime and DateTime64 columns.
///
/// ClickHouse dates have no time zone: a Date column gives midnight UTC, and inserting uses the UTC day.
/// `Date` keeps about 100 ns; read DateTime64(9) as `Int64` to get exact nanoseconds.
///
/// Date and DateTime columns round down, to the day or second the moment belongs to. DateTime64 rounds to the closest
/// tick, because most fractions of a second have no exact `Date`: 0.123 is stored as something like 0.12299999.
extension Date: CHValue {
    private static let secondsPerDay = 86_400.0
    // Seconds from 1970 to 2001, where `Date` counts from.
    private static let referenceDate = Int64(Date.timeIntervalBetween1970AndReferenceDate)

    public static func value(in column: CHColumn, at row: Int) throws -> Date {
        switch (column.type, column.storage) {
        case (.date, .uint16(let v)): return Date(timeIntervalSince1970: Double(v[row]) * secondsPerDay)
        case (.date32, .int32(let v)): return Date(timeIntervalSince1970: Double(v[row]) * secondsPerDay)
        case (.dateTime, .uint32(let v)): return Date(timeIntervalSince1970: Double(v[row]))
        case (.dateTime64(let scale, _), .int64(let v)):
            let ticks = ticksPerSecond(scale)
            // Convert whole seconds and the fraction separately; a single Double loses precision on large timestamps.
            let (seconds, rest) = v[row].quotientAndRemainder(dividingBy: ticks)
            return Date(
                timeIntervalSinceReferenceDate: (Double(seconds) - Double(referenceDate)) + Double(rest) / Double(ticks)
            )
        default: throw column.mismatch(Self.self)
        }
    }

    public static func column(of type: CHType, _ values: [Date]) throws -> CHColumn {
        /// Floors, so times before 1970 stay on the right day.
        func units<T: FixedWidthInteger>(_ secondsPerUnit: Double, _: T.Type = T.self) throws -> [T] {
            try values.enumerated().map { row, date in
                guard let result = T(exactly: (date.timeIntervalSince1970 / secondsPerUnit).rounded(.down)) else {
                    throw doesNotFit(date, type, at: row)
                }
                return result
            }
        }
        switch type {
        case .date: return CHColumn(type: type, storage: .uint16(try units(secondsPerDay)))
        case .date32: return CHColumn(type: type, storage: .int32(try units(secondsPerDay)))
        case .dateTime: return CHColumn(type: type, storage: .uint32(try units(1)))
        case .dateTime64(let scale, _):
            let ticks = ticksPerSecond(scale)
            return CHColumn(type: type, storage: .int64(try values.enumerated().map { row, date in
                guard let result = Self.ticks(date, perSecond: ticks) else { throw doesNotFit(date, type, at: row) }
                return result
            }))
        default: throw cannotStore(type)
        }
    }

    private static func doesNotFit(_ date: Date, _ type: CHType, at row: Int) -> CHError {
        // Printing such a date itself can crash: Foundation on Linux traps far from the present.
        cannotStore("\(date.timeIntervalSince1970) (seconds since 1970)", type, at: row)
    }

    private static func ticks(_ date: Date, perSecond ticks: Int64) -> Int64? {
        let time = date.timeIntervalSinceReferenceDate
        let seconds = time.rounded(.down)
        // The first check also rejects NaN and infinity, which would trap in the conversion of the fraction.
        guard let whole = Int64(exactly: seconds) else { return nil }
        let (sinceEpoch, overflow1) = whole.addingReportingOverflow(referenceDate)
        let (scaled, overflow2) = sinceEpoch.multipliedReportingOverflow(by: ticks)
        let (result, overflow3) = scaled.addingReportingOverflow(Int64(((time - seconds) * Double(ticks)).rounded()))
        return overflow1 || overflow2 || overflow3 ? nil : result
    }

    private static func ticksPerSecond(_ scale: Int) -> Int64 {
        (0..<scale).reduce(1) { result, _ in result * 10 }
    }
}
