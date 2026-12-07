#if canImport(CoreBluetooth)
@preconcurrency import CoreBluetooth
import Foundation

/// All CoreBluetooth state, here and in the connection, is touched only on `queue`.
final class CoreBluetoothTransport: NSObject, BLETransport, @unchecked Sendable {
    private static let connectTimeout: TimeInterval = 10

    private let queue = DispatchQueue(label: "blesync.bluetooth")
    private let service: CBUUID
    private let data: CBUUID
    private let control: CBUUID

    /// Lazy so the Bluetooth permission prompt waits until the app actually asks for something.
    private lazy var central = CBCentralManager(delegate: self, queue: queue)

    private var powerWaiters: [Waiter] = []
    private var peripherals: [UUID: CBPeripheral] = [:]
    private var found: [UUID: DiscoveredDevice] = [:]
    private var scans = 0
    private var connections: [UUID: CoreBluetoothConnection] = [:]

    init(configuration: SyncConfiguration) {
        service = CBUUID(string: configuration.serviceUUID)
        data = CBUUID(string: configuration.dataCharacteristicUUID)
        control = CBUUID(string: configuration.controlCharacteristicUUID)
        super.init()
    }

    func discover(timeout: TimeInterval) async throws -> [DiscoveredDevice] {
        try await poweredOn()
        queue.sync {
            if scans == 0 { found.removeAll() }
            scans += 1
            central.scanForPeripherals(withServices: [service])
        }
        try? await Task.sleep(nanoseconds: UInt64(max(0, timeout) * 1_000_000_000))
        let devices = queue.sync {
            scans -= 1
            if scans == 0, central.state == .poweredOn { central.stopScan() }
            return found.values.sorted { $0.rssi > $1.rssi }
        }
        try Task.checkCancellation()
        return devices
    }

    func connect(to device: DeviceID) async throws -> any BLEConnection {
        try await poweredOn()
        let connection = try queue.sync {
            let known = peripherals[device.uuid] ?? central.retrievePeripherals(withIdentifiers: [device.uuid]).first
            guard let known else { throw SyncError.deviceNotFound }

            connections[device.uuid]?.shutdown()
            let connection = CoreBluetoothConnection(
                peripheral: known, central: central, queue: queue,
                service: service, data: data, control: control
            )
            connections[device.uuid] = connection
            return connection
        }

        do {
            try await wait(for: connection.ready, timeout: Self.connectTimeout) { [self] in
                central.connect(connection.peripheral)
            }
        } catch {
            queue.sync { connection.shutdown() }
            throw error
        }
        return connection
    }

    private func poweredOn() async throws {
        let waiter = Waiter()
        try await wait(for: waiter) { [self] in
            powerWaiters.append(waiter)
            resolvePower()
        }
    }

    /// Runs `start` on the queue and suspends until something resumes `waiter`. A timeout
    /// and task cancellation count too; the first one wins.
    private func wait(
        for waiter: Waiter, timeout: TimeInterval? = nil, start: @escaping @Sendable () -> Void
    ) async throws {
        try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { continuation in
                queue.async { [self] in
                    guard waiter.attach(continuation) else { return }
                    if let timeout {
                        queue.asyncAfter(deadline: .now() + timeout) {
                            waiter.resume(throwing: SyncError.connectionFailed)
                        }
                    }
                    start()
                }
            }
        } onCancel: {
            queue.async { waiter.resume(throwing: CancellationError()) }
        }
    }

    private func resolvePower() {
        let error: SyncError?
        switch central.state {
        case .poweredOn: error = nil
        case .poweredOff, .unauthorized, .unsupported: error = .bluetoothUnavailable
        default: return
        }
        powerWaiters.forEach { $0.resume(throwing: error) }
        powerWaiters.removeAll()
    }
}

extension CoreBluetoothTransport: CBCentralManagerDelegate {
    func centralManagerDidUpdateState(_ central: CBCentralManager) {
        resolvePower()
        // Turning the radio off doesn't reliably produce disconnect callbacks, and a reset
        // invalidates every CBPeripheral we were holding.
        if central.state != .poweredOn {
            connections.values.forEach { $0.shutdown() }
            connections.removeAll()
            peripherals.removeAll()
        }
    }

    func centralManager(
        _ central: CBCentralManager, didDiscover peripheral: CBPeripheral,
        advertisementData: [String: Any], rssi: NSNumber
    ) {
        peripherals[peripheral.identifier] = peripheral
        found[peripheral.identifier] = DiscoveredDevice(
            id: DeviceID(peripheral.identifier),
            name: advertisementData[CBAdvertisementDataLocalNameKey] as? String ?? peripheral.name,
            rssi: rssi.intValue
        )
    }

    func centralManager(_ central: CBCentralManager, didConnect peripheral: CBPeripheral) {
        connections[peripheral.identifier]?.discover()
    }

    func centralManager(_ central: CBCentralManager, didFailToConnect peripheral: CBPeripheral, error: Error?) {
        connections.removeValue(forKey: peripheral.identifier)?.shutdown()
    }

    func centralManager(_ central: CBCentralManager, didDisconnectPeripheral peripheral: CBPeripheral, error: Error?) {
        // A late callback for the previous link must not take down one still being set up.
        guard connections[peripheral.identifier]?.didConnect == true else { return }
        connections.removeValue(forKey: peripheral.identifier)?.shutdown()
    }
}

private final class CoreBluetoothConnection: NSObject, BLEConnection, CBPeripheralDelegate, @unchecked Sendable {
    let incoming: AsyncStream<Data>
    let peripheral: CBPeripheral
    let ready = Waiter()
    private(set) var didConnect = false

    private let sink: AsyncStream<Data>.Continuation
    private let central: CBCentralManager
    private let queue: DispatchQueue
    private let service: CBUUID
    private let data: CBUUID
    private let control: CBUUID
    private var commands: CBCharacteristic?
    private var writes: [CheckedContinuation<Void, Error>] = []
    private var isClosed = false

    init(
        peripheral: CBPeripheral, central: CBCentralManager, queue: DispatchQueue,
        service: CBUUID, data: CBUUID, control: CBUUID
    ) {
        var sink: AsyncStream<Data>.Continuation!
        incoming = AsyncStream(Data.self, bufferingPolicy: .bufferingOldest(256)) { sink = $0 }
        self.sink = sink
        self.peripheral = peripheral
        self.central = central
        self.queue = queue
        self.service = service
        self.data = data
        self.control = control
        super.init()
        peripheral.delegate = self
    }

    func discover() {
        didConnect = true
        peripheral.discoverServices([service])
    }

    func send(_ data: Data) async throws {
        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
            queue.async { [self] in
                guard !isClosed, let commands else {
                    return continuation.resume(throwing: SyncError.notConnected)
                }
                writes.append(continuation)
                peripheral.writeValue(data, for: commands, type: .withResponse)
            }
        }
    }

    func close() async {
        queue.async { self.shutdown() }
    }

    func shutdown() {
        guard !isClosed else { return }
        isClosed = true
        sink.finish()
        ready.resume(throwing: SyncError.connectionFailed)
        writes.forEach { $0.resume(throwing: SyncError.notConnected) }
        writes.removeAll()
        peripheral.delegate = nil
        if central.state == .poweredOn {
            central.cancelPeripheralConnection(peripheral)
        }
    }

    func peripheral(_ peripheral: CBPeripheral, didDiscoverServices error: Error?) {
        guard let match = peripheral.services?.first(where: { $0.uuid == service }) else { return shutdown() }
        peripheral.discoverCharacteristics([data, control], for: match)
    }

    func peripheral(_ peripheral: CBPeripheral, didDiscoverCharacteristicsFor service: CBService, error: Error?) {
        let characteristics = service.characteristics ?? []
        commands = characteristics.first { $0.uuid == control }
        guard commands != nil, let notifier = characteristics.first(where: { $0.uuid == data }) else {
            return shutdown()
        }
        peripheral.setNotifyValue(true, for: notifier)
    }

    func peripheral(
        _ peripheral: CBPeripheral, didUpdateNotificationStateFor characteristic: CBCharacteristic, error: Error?
    ) {
        guard error == nil, characteristic.isNotifying else { return shutdown() }
        ready.resume(throwing: nil)
    }

    func peripheral(_ peripheral: CBPeripheral, didUpdateValueFor characteristic: CBCharacteristic, error: Error?) {
        guard error == nil, characteristic.uuid == data, let value = characteristic.value else { return }
        sink.yield(value)
    }

    func peripheral(_ peripheral: CBPeripheral, didWriteValueFor characteristic: CBCharacteristic, error: Error?) {
        guard !writes.isEmpty else { return }
        let continuation = writes.removeFirst()
        if error == nil {
            continuation.resume()
        } else {
            continuation.resume(throwing: SyncError.notConnected)
        }
    }

    func peripheral(_ peripheral: CBPeripheral, didModifyServices invalidatedServices: [CBService]) {
        if invalidatedServices.contains(where: { $0.uuid == service }) { shutdown() }
    }
}

/// A continuation that several callbacks may race to resume. Queue-confined.
private final class Waiter: @unchecked Sendable {
    private var continuation: CheckedContinuation<Void, Error>?
    private var result: Result<Void, Error>?

    /// False if it was resumed before the continuation existed.
    func attach(_ continuation: CheckedContinuation<Void, Error>) -> Bool {
        if let result {
            continuation.resume(with: result)
            return false
        }
        self.continuation = continuation
        return true
    }

    func resume(throwing error: Error?) {
        guard result == nil else { return }
        let outcome: Result<Void, Error> = error.map { .failure($0) } ?? .success(())
        result = outcome
        continuation?.resume(with: outcome)
        continuation = nil
    }
}
#endif
