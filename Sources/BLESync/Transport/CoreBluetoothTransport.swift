@preconcurrency import CoreBluetooth
import Foundation

private typealias GATT = (service: CBUUID, data: CBUUID, control: CBUUID)
/// Something to wait for. The first `finish` wins and later ones do nothing.
private typealias Signal = AsyncThrowingStream<Void, Error>

/// All CoreBluetooth state, here and in the connection, is touched only on `queue`.
final class CoreBluetoothTransport: NSObject, BLETransport, @unchecked Sendable {
    private static let connectTimeout: TimeInterval = 10

    private let queue = DispatchQueue(label: "blesync.bluetooth")
    private let gatt: GATT

    /// Lazy so the Bluetooth permission prompt waits until the app actually asks for something.
    private lazy var central = CBCentralManager(delegate: self, queue: queue)

    private var powerWaiters: [Signal.Continuation] = []
    private var peripherals: [UUID: CBPeripheral] = [:]
    private var found: [UUID: DiscoveredDevice] = [:]
    private var scans = 0
    private var connections: [UUID: CoreBluetoothConnection] = [:]

    init(configuration: SyncConfiguration) {
        gatt = (CBUUID(string: configuration.serviceUUID),
                CBUUID(string: configuration.dataCharacteristicUUID),
                CBUUID(string: configuration.controlCharacteristicUUID))
        super.init()
    }

    // MARK: - Discovery and connection
    func discover(timeout: TimeInterval) async throws -> [DiscoveredDevice] {
        try await poweredOn()
        queue.sync {
            if scans == 0 { found.removeAll() }
            scans += 1
            central.scanForPeripherals(withServices: [gatt.service])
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
            let connection = CoreBluetoothConnection(peripheral: known, central: central, queue: queue, gatt: gatt)
            connections[device.uuid] = connection
            central.connect(known)
            queue.asyncAfter(deadline: .now() + Self.connectTimeout) { [ready = connection.ready.continuation] in
                ready.finish(throwing: SyncError.connectionFailed)
            }
            return connection
        }

        do {
            try await wait(for: connection.ready.stream)
        } catch {
            queue.sync { connection.shutdown() }
            throw error
        }
        return connection
    }

    private func poweredOn() async throws {
        let (stream, waiter) = Signal.makeStream()
        queue.async { [self] in
            powerWaiters.append(waiter)
            resolvePower()
        }
        try await wait(for: stream)
    }

    private func wait(for signal: Signal) async throws {
        for try await _ in signal {}
        // A cancelled stream just ends, which would otherwise read as success.
        try Task.checkCancellation()
    }

    private func resolvePower() {
        let error: SyncError?
        switch central.state {
        case .poweredOn: error = nil
        case .poweredOff, .unauthorized, .unsupported: error = .bluetoothUnavailable
        default: return
        }
        powerWaiters.forEach { $0.finish(throwing: error) }
        powerWaiters.removeAll()
    }
}

// MARK: - CBCentralManagerDelegate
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

    func centralManager(_ central: CBCentralManager, didDiscover peripheral: CBPeripheral,
                        advertisementData: [String: Any], rssi: NSNumber) {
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

// MARK: - Connection
private final class CoreBluetoothConnection: NSObject, BLEConnection, CBPeripheralDelegate, @unchecked Sendable {
    let incoming: AsyncStream<Data>
    private let peripheral: CBPeripheral
    let ready = Signal.makeStream()
    private(set) var didConnect = false

    private let sink: AsyncStream<Data>.Continuation
    private let central: CBCentralManager
    private let queue: DispatchQueue
    private let gatt: GATT
    private var commands: CBCharacteristic?
    private var writes: [CheckedContinuation<Void, Error>] = []
    private var isClosed = false

    init(peripheral: CBPeripheral, central: CBCentralManager, queue: DispatchQueue, gatt: GATT) {
        (incoming, sink) = AsyncStream.makeStream(of: Data.self, bufferingPolicy: .bufferingOldest(256))
        self.peripheral = peripheral
        self.central = central
        self.queue = queue
        self.gatt = gatt
        super.init()
        peripheral.delegate = self
    }

    func discover() {
        didConnect = true
        peripheral.discoverServices([gatt.service])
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
        ready.continuation.finish(throwing: SyncError.connectionFailed)
        writes.forEach { $0.resume(throwing: SyncError.notConnected) }
        writes.removeAll()
        peripheral.delegate = nil
        if central.state == .poweredOn { central.cancelPeripheralConnection(peripheral) }
    }

    // MARK: - CBPeripheralDelegate
    func peripheral(_ peripheral: CBPeripheral, didDiscoverServices error: Error?) {
        guard let match = peripheral.services?.first(where: { $0.uuid == gatt.service }) else { return shutdown() }
        peripheral.discoverCharacteristics([gatt.data, gatt.control], for: match)
    }

    func peripheral(_ peripheral: CBPeripheral, didDiscoverCharacteristicsFor service: CBService, error: Error?) {
        let characteristics = service.characteristics ?? []
        commands = characteristics.first { $0.uuid == gatt.control }
        guard commands != nil, let notifier = characteristics.first(where: { $0.uuid == gatt.data }) else {
            return shutdown()
        }
        peripheral.setNotifyValue(true, for: notifier)
    }

    func peripheral(_ peripheral: CBPeripheral,
                    didUpdateNotificationStateFor characteristic: CBCharacteristic, error: Error?) {
        guard error == nil, characteristic.isNotifying else { return shutdown() }
        ready.continuation.finish()
    }

    func peripheral(_ peripheral: CBPeripheral, didUpdateValueFor characteristic: CBCharacteristic, error: Error?) {
        guard error == nil, characteristic.uuid == gatt.data, let value = characteristic.value else { return }
        sink.yield(value)
    }

    func peripheral(_ peripheral: CBPeripheral, didWriteValueFor characteristic: CBCharacteristic, error: Error?) {
        guard !writes.isEmpty else { return }
        writes.removeFirst().resume(with: error == nil ? .success(()) : .failure(SyncError.notConnected))
    }

    func peripheral(_ peripheral: CBPeripheral, didModifyServices invalidatedServices: [CBService]) {
        if invalidatedServices.contains(where: { $0.uuid == gatt.service }) { shutdown() }
    }
}
