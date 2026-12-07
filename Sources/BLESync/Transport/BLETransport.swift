import Foundation

/// Everything the sync engine needs from a radio. CoreBluetooth implements it for
/// real devices, the simulator implements it in-process for tests.
///
/// `package` visibility: other targets in this package (simulator, tests, demo)
/// can see it, apps using the library can't.
package protocol BLETransport: Sendable {
    func discover(timeout: TimeInterval) async throws -> [DiscoveredDevice]
    func connect(to device: DeviceID) async throws -> any BLEConnection
}

package protocol BLEConnection: AnyObject, Sendable {
    /// Notifications from the device. Finishes when the link drops.
    /// Implementations should use a bounded buffer; dropping packets is fine because
    /// the protocol recovers, growing without limit is not.
    var incoming: AsyncStream<Data> { get }

    func send(_ data: Data) async throws

    /// Idempotent.
    func close() async
}
