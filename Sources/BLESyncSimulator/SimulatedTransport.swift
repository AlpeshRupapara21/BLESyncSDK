import BLESync
import Foundation

/// Stands in for the radio, with a single `SimulatedDevice` in range.
public struct SimulatedTransport: BLETransport {
    public let device: SimulatedDevice

    public init(device: SimulatedDevice) {
        self.device = device
    }

    package func discover(timeout: TimeInterval) async throws -> [DiscoveredDevice] {
        guard await device.isReachable else { return [] }
        return [DiscoveredDevice(id: device.id, name: "Simulated Band", rssi: -50)]
    }

    package func connect(to id: DeviceID) async throws -> any BLEConnection {
        guard id == device.id else { throw SyncError.deviceNotFound }
        return try await device.connect()
    }
}

final class SimulatedConnection: BLEConnection {
    let incoming: AsyncStream<Data>
    private let sink: AsyncStream<Data>.Continuation
    private let device: SimulatedDevice

    init(device: SimulatedDevice) {
        var sink: AsyncStream<Data>.Continuation!
        incoming = AsyncStream(Data.self, bufferingPolicy: .bufferingOldest(512)) { sink = $0 }
        self.sink = sink
        self.device = device
    }

    func send(_ data: Data) async throws {
        try await device.receive(data, from: self)
    }

    func close() async {
        await device.close(self)
    }

    func deliver(_ packet: Data) {
        sink.yield(packet)
    }

    func finish() {
        sink.finish()
    }
}

extension BLESyncClient {
    /// A client wired to an in-process device. Pass `seed` and `sleep` to make reconnect
    /// timing repeatable.
    public init(
        configuration: SyncConfiguration,
        simulating device: SimulatedDevice,
        seed: UInt64 = 1,
        sleep: @escaping @Sendable (TimeInterval) async throws -> Void = {
            try await Task.sleep(nanoseconds: UInt64($0 * 1_000_000_000))
        }
    ) throws {
        try self.init(
            configuration: configuration, transport: SimulatedTransport(device: device), seed: seed, sleep: sleep
        )
    }
}
