import Foundation

public struct SyncConfiguration: Sendable {
    /// Where the record journal lives. One directory per device is a good idea.
    public var storageDirectory: URL

    /// GATT layout. Plain strings so the public API stays free of CoreBluetooth types; they
    /// must be valid UUIDs, CoreBluetooth traps on anything else.
    public var serviceUUID = "6E40FF00-B5A3-F393-E0A9-E50E24DCCA9E"
    public var dataCharacteristicUUID = "6E40FF01-B5A3-F393-E0A9-E50E24DCCA9E"
    public var controlCharacteristicUUID = "6E40FF02-B5A3-F393-E0A9-E50E24DCCA9E"

    /// How many un-ACKed records the device may have in flight. This is also the
    /// size of the reorder buffer on our side.
    public var window: Int = 16

    /// No progress for this long while records are pending means we re-request.
    public var stallTimeout: TimeInterval = 3
    /// After this many re-requests without progress we drop the link and reconnect.
    public var maxStallRetries = 4

    public var reconnect = ReconnectPolicy()

    /// Largest record payload we'll accept. Anything bigger is treated as garbage.
    public var maxPayloadSize = 4096

    public var logHandler: (any SyncLogHandler)? = OSLogHandler()

    public init(storageDirectory: URL) {
        self.storageDirectory = storageDirectory
    }
}

public struct ReconnectPolicy: Sendable {
    public var initialDelay: TimeInterval = 0.5
    public var maxDelay: TimeInterval = 30
    /// 0...1, fraction of the delay that's randomised so a fleet of phones doesn't
    /// hammer at the same instant.
    public var jitter: Double = 0.2
    /// nil = keep trying forever.
    public var maxAttempts: Int? = nil

    public init() {}
}
