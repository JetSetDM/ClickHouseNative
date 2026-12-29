import Foundation

/// Everything the driver can throw, except `CancellationError` and the `DecodingError`/`EncodingError` of `Codable`.
public enum CHError: Error, Sendable {
    /// The server rejected or aborted the query. The client stays usable.
    case server(CHServerError)
    /// There was no connection for the query: the server cannot be reached, or all connections are in use. Nothing was
    /// sent, so it is safe to try again.
    case unavailable(String)
    /// The server did not answer in time. It may have run the query or still be running it.
    case timeout(String)
    /// The network failed or the server closed the connection. The query may have been run. The next one reconnects.
    case connection(String)
    /// The encrypted connection was not established, for example because the certificate is not trusted.
    case tls(String)
    /// `close()` was called on the client.
    case clientClosed
    /// The statement changes the session, but queries of a client use different connections. Run it in `withSession`.
    case needsSession(String)
    case invalidConfiguration(String)
    /// A value does not fit the requested Swift type or the column type.
    case invalidValue(String)
    /// The server sent something this driver does not know how to read.
    case unsupported(String)
    /// The data from the server is damaged or breaks the protocol.
    case malformedData(String)
    /// A result can be read only once.
    case resultAlreadyRead
}

/// An error reported by ClickHouse.
public struct CHServerError: Error, Sendable, Hashable {
    /// The code from `system.errors`, for example 60 for UNKNOWN_TABLE.
    public let code: Int
    public let name: String
    public let message: String
    public let stackTrace: String
    /// The errors behind this one, the closest first.
    public let causes: [CHServerError]
}

extension CHServerError: CustomStringConvertible {
    public var description: String {
        ([self] + causes).map { "ClickHouse error \($0.code) (\($0.name)): \($0.message)" }.joined(separator: "; caused by ")
    }
}

extension CHError: CustomStringConvertible, LocalizedError {
    public var description: String {
        switch self {
        case .server(let error): return error.description
        case .unavailable(let text), .timeout(let text), .connection(let text), .tls(let text), .needsSession(let text),
             .invalidConfiguration(let text), .invalidValue(let text), .unsupported(let text), .malformedData(let text): return text
        case .clientClosed: return "The client is closed"
        case .resultAlreadyRead: return "The result was read already; run the query again or keep the values"
        }
    }

    public var errorDescription: String? { description }
}

/// Internal signal: the packet continues in bytes that have not arrived yet.
struct CHIncompleteData: Error {}
