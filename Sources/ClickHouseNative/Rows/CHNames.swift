import Synchronization

/// The names of columns or tuple elements, for finding the one that a property means.
///
/// An exact match wins, then the same name in snake case (`userID` and `user_id`), then a name that differs only in
/// case and underscores, if there is just one.
final class CHNames: Sendable {
    let names: [String]
    // Anything but an exact match takes a while to find, and every row asks for the same names.
    private let known = Mutex<[String: Int?]>([:])

    init(_ names: [String]) {
        self.names = names
    }

    @inline(__always)
    func index(of name: String) -> Int? {
        for index in 0..<names.count where isSameName(names[index], name) { return index }
        return similarIndex(of: name)
    }

    @inline(never)
    private func similarIndex(of name: String) -> Int? {
        known.withLock { known in
            if let index = known[name] { return index }
            let index = findSimilar(name)
            known[name] = index
            return index
        }
    }

    private func findSimilar(_ name: String) -> Int? {
        let snakeCase = Self.snakeCase(name)
        if let index = names.firstIndex(where: { isSameName($0, snakeCase) }) { return index }
        let simple = Self.simplified(name)
        let similar = names.indices.filter { Self.simplified(names[$0]) == simple }
        return similar.count == 1 ? similar[0] : nil
    }

    /// `userName` becomes `user_name` and `lastURLSeen` becomes `last_url_seen`.
    static func snakeCase(_ name: String) -> String {
        var result = ""
        let characters = Array(name)
        for (index, character) in characters.enumerated() {
            if character.isUppercase, index > 0, characters[index - 1] != "_" {
                let startsWord = !characters[index - 1].isUppercase
                    || (index + 1 < characters.count && characters[index + 1].isLowercase)
                if startsWord { result.append("_") }
            }
            result += character.lowercased()
        }
        return result
    }

    private static func simplified(_ name: String) -> String {
        name.replacing("_", with: "").lowercased()
    }

    var list: String { names.joined(separator: ", ") }
}
