import Foundation

/// A single health record pulled from the wearable.
///
/// Records are identified by a monotonically increasing `id` that the device keeps
/// across reboots. `bootID` tells you which power cycle produced the record, which
/// matters if you need to reason about the device clock.
public struct SyncRecord: Sendable, Hashable {
    public let id: UInt32
    public let bootID: UInt32
    /// Device time in milliseconds since 1970.
    public let timestampMillis: UInt64
    public let type: RecordType
    public let payload: Data
    public let crc: UInt32

    public var timestamp: Date {
        Date(timeIntervalSince1970: TimeInterval(timestampMillis) / 1000)
    }

    public init(id: UInt32, bootID: UInt32, timestampMillis: UInt64, type: RecordType, payload: Data, crc: UInt32) {
        self.id = id
        self.bootID = bootID
        self.timestampMillis = timestampMillis
        self.type = type
        self.payload = payload
        self.crc = crc
    }
}

// Keep payloads out of print()/logs by accident.
extension SyncRecord: CustomStringConvertible {
    public var description: String {
        "SyncRecord(id: \(id), boot: \(bootID), type: \(type.rawValue), \(payload.count) bytes)"
    }
}

public struct RecordType: RawRepresentable, Sendable, Hashable {
    public let rawValue: UInt8
    public init(rawValue: UInt8) { self.rawValue = rawValue }

    public static let heartRate = RecordType(rawValue: 1)
    public static let steps = RecordType(rawValue: 2)
    public static let spo2 = RecordType(rawValue: 3)
    public static let temperature = RecordType(rawValue: 4)
    public static let sleep = RecordType(rawValue: 5)
}
