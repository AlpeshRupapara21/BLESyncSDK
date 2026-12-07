import Foundation

public enum SyncEvent: Sendable, Equatable {
    case connecting(attempt: Int)
    case connected
    case disconnected
    /// The device reported a new boot id since we last talked to it.
    case deviceRebooted(bootID: UInt32)
    /// These records were overwritten in the device's ring buffer before we could
    /// fetch them. They can't be recovered.
    case recordsLost(ClosedRange<UInt32>)
    /// Everything the device had has been persisted locally.
    case caughtUp(lastRecordID: UInt32)
    /// Reconnect attempts ran out.
    case gaveUp
    case failed(SyncError)
}

public enum SyncError: Error, Sendable, Equatable {
    case bluetoothUnavailable
    case deviceNotFound
    case connectionFailed
    case notConnected
    case alreadySyncing
    /// The device's record counter went backwards (factory reset / flash wipe).
    /// Local data is kept; sync stops so nothing gets silently mixed up.
    case deviceSequenceReset
    case storageFailure(String)
}
