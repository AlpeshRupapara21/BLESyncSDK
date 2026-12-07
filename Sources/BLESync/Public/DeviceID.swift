import Foundation

/// Opaque handle for a wearable. Wraps the platform identifier without exposing it
/// in logs.
public struct DeviceID: Sendable, Hashable, Codable {
    package let uuid: UUID

    package init(_ uuid: UUID) {
        self.uuid = uuid
    }

    /// Restore an id you stored earlier (e.g. to reconnect on next launch).
    public init?(storedValue: String) {
        guard let uuid = UUID(uuidString: storedValue) else { return nil }
        self.uuid = uuid
    }

    /// A string you can persist to reconnect later.
    public var storedValue: String { uuid.uuidString }

    /// Short non-reversible tag used in logs, e.g. `dev#9c1f`.
    var redacted: String {
        // FNV-1a, good enough to tell devices apart in a log without leaking the id.
        var hash: UInt32 = 2_166_136_261
        for byte in uuid.uuidString.utf8 {
            hash ^= UInt32(byte)
            hash = hash &* 16_777_619
        }
        return "dev#" + String(hash & 0xFFFF, radix: 16)
    }
}

extension DeviceID: CustomStringConvertible {
    public var description: String { redacted }
}

public struct DiscoveredDevice: Sendable, Hashable, Identifiable {
    public let id: DeviceID
    public let name: String?
    public let rssi: Int

    package init(id: DeviceID, name: String?, rssi: Int) {
        self.id = id
        self.name = name
        self.rssi = rssi
    }
}
