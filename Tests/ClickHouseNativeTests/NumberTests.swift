import Foundation
import Testing
@testable import ClickHouseNative

@Suite struct NumberTests {
    @Test func int256PrintsAndParses() {
        let samples = [
            "0", "-1", "9999999999999999999", "10000000000000000000", "170141183460469231731687303715884105728",
            CHInt256.max.description, CHInt256.min.description
        ]
        for text in samples { #expect(CHInt256(text)?.description == text) }
        #expect(CHInt256.max.description == "57896044618658097711785492504343953926634992332820282019728792003956564819967")
        #expect(CHUInt256.max.description == "115792089237316195423570985008687907853269984665640564039457584007913129639935")
        for text in ["", "-", "1x", "57896044618658097711785492504343953926634992332820282019728792003956564819968", "٣"] {
            #expect(CHInt256(text) == nil, "\(text)")
        }
    }

    @Test func int256ConvertsAndCompares() {
        #expect(Int(exactly: CHInt256(exactly: -5)!) == -5)
        #expect(UInt8(exactly: CHInt256(exactly: 256)!) == nil)
        #expect(UInt128(exactly: CHInt256(exactly: UInt128.max)!) == .max)
        #expect(Int128(exactly: CHInt256.max) == nil)
        let sorted: [CHInt256] = [.min, -2, -1, 0, 1, CHInt256(exactly: UInt128.max)!, .max]
        #expect(sorted.shuffled().sorted() == sorted)
    }

    @Test func decimalPrintsAndParses() {
        for text in ["0", "-0.01", "12.50", "123456789012345678901234567890123456789012345678901234567890.1234567890123456"] {
            #expect(CHDecimal(text)?.description == text)
        }
        #expect(CHDecimal(".5")?.description == "0.5" && CHDecimal("+3.")?.description == "3")
        for text in ["", "-", ".", "1e3", "1.2.3", "1,5", "٣"] { #expect(CHDecimal(text) == nil, "\(text)") }
    }

    @Test func decimalComparesByValue() {
        #expect(CHDecimal("1.5") == CHDecimal("1.50") && CHDecimal("1.5").hashValue == CHDecimal("1.500").hashValue)
        let huge = CHDecimal(unscaled: .max, scale: 0)!, tiny = CHDecimal(unscaled: 1, scale: 76)!
        let sorted = [CHDecimal(unscaled: .min, scale: 0)!, CHDecimal("-1.5")!, 0, tiny, CHDecimal("0.2")!, 1, huge]
        #expect(sorted.shuffled().sorted() == sorted)
        #expect(CHDecimal(unscaled: 1, scale: 77) == nil && CHDecimal(unscaled: 1, scale: -1) == nil)
    }

    @Test func numbersAreCodedAsText() throws {
        struct Model: Codable, Equatable { let price: CHDecimal, big: CHInt256, unsigned: CHUInt256 }
        let model = Model(price: CHDecimal("12.50")!, big: .min, unsigned: .max)
        let json = try JSONEncoder().encode(model)
        #expect(String(decoding: json, as: UTF8.self).contains(#""price":"12.50""#))
        #expect(try JSONDecoder().decode(Model.self, from: json) == model)
        #expect(throws: DecodingError.self) { try JSONDecoder().decode(Model.self, from: Data(#"{"price":"x","big":"1","unsigned":"1"}"#.utf8)) }
    }

    @Test func decimalConvertsToFoundationTypes() throws {
        #expect(CHDecimal(Decimal(string: "-12.345")!)?.description == "-12.345")
        #expect(Decimal(exactly: CHDecimal("99999999999999999999999999999999999999")!) == Decimal(string: "99999999999999999999999999999999999999"))
        #expect(Decimal(exactly: CHDecimal(String(repeating: "7", count: 60))!) == nil)
        #expect(Decimal(exactly: CHDecimal("25" + String(repeating: "0", count: 50))!) == Decimal(string: "25" + String(repeating: "0", count: 50)))
        #expect(CHDecimal(Decimal.nan) == nil)
        #expect(Double(CHDecimal("0.1")!) == 0.1 && Double(CHDecimal("-123456789012345678901.5")!) == -123456789012345678901.5)
    }
}
