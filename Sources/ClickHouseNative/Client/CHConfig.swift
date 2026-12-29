import Foundation
import Logging
import NIOCore
import NIOPosix

/// How to reach and use a ClickHouse server.
public struct CHConfig: Sendable {
    /// Servers to choose from, for example the replicas of a cluster. Every connection uses one of them.
    public var hosts: [CHHost]
    public var hostSelection: HostSelection
    public var database: String
    public var user: String
    public var password: String
    /// nil connects without encryption.
    public var tls: CHTLS?
    /// Compresses data in both directions with LZ4.
    public var compression: Bool
    /// Settings for every query. Settings passed with a query win.
    public var settings: CHSettings

    /// Covers the TCP connection, the TLS handshake and the login together, for all hosts.
    public var connectTimeout: Duration
    /// The longest wait for the next piece of a response. It does not limit most queries as a whole, because the server
    /// reports progress all the time; use the `max_execution_time` setting for that. But it does limit statements that
    /// send nothing until they are done, such as `OPTIMIZE ... FINAL` or `ALTER ... UPDATE` with `mutations_sync`. Give
    /// those more time with their `timeout` parameter. nil waits forever.
    public var queryTimeout: Duration?
    /// Shown in `system.query_log`.
    public var clientName: String
    public var socket: SocketOptions
    public var pool: PoolOptions
    /// Gets connections and queries at the level `debug` and the SQL at `trace`. Values of parameters and passwords are
    /// never logged. nil turns logging off.
    public var logger: Logger?
    /// The threads that do the network work; by default those that all users of SwiftNIO share. They also decode the
    /// data. If something else on them must never wait for that, give the client a `MultiThreadedEventLoopGroup` of its
    /// own, and shut it down after closing the client.
    public var eventLoopGroup: (any EventLoopGroup)?

    public enum HostSelection: Sendable {
        /// Every new connection starts with the next host.
        case roundRobin
        case random
    }

    public struct SocketOptions: Sendable {
        public var keepAlive = true
        /// Buffer sizes in bytes; nil leaves the system default.
        public var sendBuffer: Int?
        public var receiveBuffer: Int?

        public init() {}
    }

    /// A client opens connections when it needs them and keeps them for the next queries.
    public struct PoolOptions: Sendable {
        /// Every running query, every insert and every result that is still being read takes one connection. When all
        /// are taken, further queries wait.
        public var maxConnections = 8
        /// The longest wait for a free connection. nil waits forever.
        public var waitTimeout: Duration? = .seconds(60)
        /// Loops over results that run queries of their own can take all connections and wait for one another. The client
        /// notices that and moves the rest of such results to memory, up to this size for all of them together.
        public var maxBufferedBytes = 256 << 20
        /// A connection that has not been used for so long is closed.
        public var maxIdleTime: Duration = .seconds(300)

        public init() {}
    }

    public init(
        hosts: [CHHost],
        hostSelection: HostSelection = .roundRobin,
        database: String = "default",
        user: String = "default",
        password: String = "",
        tls: CHTLS? = nil,
        compression: Bool = true,
        settings: CHSettings = [:],
        connectTimeout: Duration = .seconds(10),
        queryTimeout: Duration? = .seconds(60),
        clientName: String = "ClickHouseNative"
    ) {
        self.hosts = hosts
        self.hostSelection = hostSelection
        self.database = database
        self.user = user
        self.password = password
        self.tls = tls
        self.compression = compression
        self.settings = settings
        self.connectTimeout = connectTimeout
        self.queryTimeout = queryTimeout
        self.clientName = clientName
        socket = SocketOptions()
        pool = PoolOptions()
    }

    /// The same for a single host.
    /// - Parameter port: 9000 without TLS and 9440 with it by default.
    public init(
        host: String,
        port: Int? = nil,
        database: String = "default",
        user: String = "default",
        password: String = "",
        tls: CHTLS? = nil,
        compression: Bool = true,
        settings: CHSettings = [:],
        connectTimeout: Duration = .seconds(10),
        queryTimeout: Duration? = .seconds(60),
        clientName: String = "ClickHouseNative"
    ) {
        self.init(
            hosts: [CHHost(host, port: port)],
            database: database,
            user: user,
            password: password,
            tls: tls,
            compression: compression,
            settings: settings,
            connectTimeout: connectTimeout,
            queryTimeout: queryTimeout,
            clientName: clientName
        )
    }

    func port(of host: CHHost) -> Int {
        host.port ?? (tls == nil ? 9000 : 9440)
    }

    var eventLoops: any EventLoopGroup { eventLoopGroup ?? MultiThreadedEventLoopGroup.singleton }
}

public struct CHHost: Sendable, Hashable {
    public var name: String
    /// nil means the standard port: 9000, or 9440 with TLS.
    public var port: Int?

    public init(_ name: String, port: Int? = nil) {
        self.name = name
        self.port = port
    }
}

/// Encryption of the connection.
public struct CHTLS: Sendable {
    public enum Verification: Sendable {
        /// Checks the certificate chain and that the certificate belongs to the host name or IP address.
        case full
        /// Accepts any certificate. Only for tests: it does not protect from impersonation.
        case none
    }

    /// Where a certificate or a key in PEM format comes from.
    public enum Source: Sendable {
        case file(String)
        case pem(Data)
    }

    public struct ClientCertificate: Sendable {
        public var certificate: Source
        public var key: Source

        public init(certificate: Source, key: Source) {
            self.certificate = certificate
            self.key = key
        }
    }

    public var verification: Verification
    /// Authorities to trust instead of the system ones.
    public var authorities: Source?
    /// For servers that ask clients for a certificate.
    public var clientCertificate: ClientCertificate?

    public init(verification: Verification = .full, authorities: Source? = nil, clientCertificate: ClientCertificate? = nil) {
        self.verification = verification
        self.authorities = authorities
        self.clientCertificate = clientCertificate
    }
}

extension CHConfig: CustomStringConvertible, CustomReflectable {
    /// Everything important but the password, so that a printed configuration gives no secrets away.
    public var description: String {
        let addresses = hosts.map { "\($0.name):\(port(of: $0))" }.joined(separator: ", ")
        return "CHConfig(\(user)@\(addresses)/\(database), TLS \(tls == nil ? "off" : "on"), at most \(pool.maxConnections) connections)"
    }

    public var customMirror: Mirror {
        Mirror(self, children: ["description": description])
    }
}

/// ClickHouse settings by name: `["max_threads": 4, "extremes": true]`.
public typealias CHSettings = [String: any CHSettingValue]

/// What a setting can be: a number, a `Bool` or a `String`.
public protocol CHSettingValue: Sendable {
    /// The value as ClickHouse writes it.
    var settingText: String { get }
}

extension String: CHSettingValue { public var settingText: String { self } }
extension Bool: CHSettingValue { public var settingText: String { self ? "1" : "0" } }
extension Int: CHSettingValue { public var settingText: String { String(self) } }
extension Int32: CHSettingValue { public var settingText: String { String(self) } }
extension Int64: CHSettingValue { public var settingText: String { String(self) } }
extension UInt: CHSettingValue { public var settingText: String { String(self) } }
extension UInt32: CHSettingValue { public var settingText: String { String(self) } }
extension UInt64: CHSettingValue { public var settingText: String { String(self) } }
extension Double: CHSettingValue { public var settingText: String { String(self) } }

extension Duration {
    var seconds: Double {
        Double(components.seconds) + Double(components.attoseconds) / 1e18
    }
}
