import Foundation
import os

public enum SyncLogLevel: Int, Sendable, Comparable {
    case debug, info, warning, error

    public static func < (lhs: Self, rhs: Self) -> Bool { lhs.rawValue < rhs.rawValue }
}

/// Plug in your own sink (Datadog, a file, whatever).
///
/// The SDK only ever passes counts, record ids, states and redacted device tags here.
/// Payloads, timestamps and raw device identifiers never reach a log handler.
public protocol SyncLogHandler: Sendable {
    func log(_ level: SyncLogLevel, _ message: String, metadata: [String: String])
}

public struct OSLogHandler: SyncLogHandler {
    public var minimumLevel: SyncLogLevel

    public init(minimumLevel: SyncLogLevel = .info) {
        self.minimumLevel = minimumLevel
    }

    public func log(_ level: SyncLogLevel, _ message: String, metadata: [String: String]) {
        guard level >= minimumLevel else { return }
        let meta = metadata.sorted { $0.key < $1.key }.map { " \($0.key)=\($0.value)" }.joined()
        let type: OSLogType = level == .debug ? .debug : level == .info ? .info : .error
        Logger(subsystem: "com.luna.blesync", category: "sync")
            .log(level: type, "\(message, privacy: .public)\(meta, privacy: .public)")
    }
}

struct Log: Sendable {
    let handler: (any SyncLogHandler)?

    func debug(_ msg: String, _ meta: [String: String] = [:]) { handler?.log(.debug, msg, metadata: meta) }
    func info(_ msg: String, _ meta: [String: String] = [:]) { handler?.log(.info, msg, metadata: meta) }
    func warning(_ msg: String, _ meta: [String: String] = [:]) { handler?.log(.warning, msg, metadata: meta) }
    func error(_ msg: String, _ meta: [String: String] = [:]) { handler?.log(.error, msg, metadata: meta) }
}
