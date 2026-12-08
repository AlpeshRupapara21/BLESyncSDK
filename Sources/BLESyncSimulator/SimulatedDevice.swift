import BLESync
import Foundation

/// An in-process wearable: a ring buffer of records that speaks the sync protocol.
public actor SimulatedDevice {
    private static let baseTimestamp: UInt64 = 1_700_000_000_000
    private static let types: [RecordType] = [.heartRate, .steps, .spo2, .temperature, .sleep]

    public nonisolated let id: DeviceID

    // Survives reboots.
    public private(set) var bootID: UInt32 = 1
    public private(set) var oldestID: UInt32 = 1
    public private(set) var nextID: UInt32 = 1
    private var buffer: [UInt32: Data] = [:]
    private let capacity: Int

    // Per connection.
    private var link: SimulatedConnection?
    private var isStreaming = false
    private var sendCursor: UInt32 = 1
    private var ackedThrough: UInt32 = 0
    private var window: UInt32 = 0
    private var outbox: [Data] = []
    private var held: Data?
    private var packetsOnLink = 0
    private var isDraining = false

    private let mtu: Int
    private let faults: FaultPlan
    private var contentRandom: SeededGenerator
    private var faultRandom: SeededGenerator
    private var failingConnects = 0
    public private(set) var isReachable = true

    /// Every ACK the phone wrote, including ones the link then "lost".
    public private(set) var ackLog: [UInt32] = []
    private var onAck: (@Sendable (UInt32) -> Void)?
    /// How many times each record id has been put on the air.
    public private(set) var sentCounts: [UInt32: Int] = [:]

    public init(seed: UInt64, bufferCapacity: Int, mtu: Int = 20, faults: FaultPlan = .none) {
        var identity = SeededGenerator(seed: seed)
        let bytes = (0..<16).map { _ in UInt8.random(in: .min ... .max, using: &identity) }
        let uuid = bytes.withUnsafeBytes { UUID(uuid: $0.loadUnaligned(as: uuid_t.self)) }

        id = DeviceID(uuid)
        capacity = max(1, bufferCapacity)
        self.mtu = mtu
        self.faults = faults
        contentRandom = SeededGenerator(seed: identity.next())
        faultRandom = SeededGenerator(seed: identity.next())
    }

    public var isConnected: Bool { link != nil }

    // MARK: - Records
    /// Records new measurements, overwriting the oldest once the buffer is full. A connected
    /// phone gets them straight away.
    public func generate(count: Int) {
        for _ in 0..<max(0, count) {
            let length = Int.random(in: 4...64, using: &contentRandom)
            let payload = Data((0..<length).map { _ in UInt8.random(in: .min ... .max, using: &contentRandom) })
            buffer[nextID] = RecordCodec.encode(
                id: nextID, bootID: bootID,
                timestampMillis: Self.baseTimestamp + UInt64(nextID) * 1000,
                type: Self.types[Int(nextID - 1) % Self.types.count],
                payload: payload
            )
            nextID += 1
            if buffer.count > capacity {
                buffer[oldestID] = nil
                oldestID += 1
            }
        }
        pump()
    }

    // MARK: - Control
    public func disconnect() {
        link?.finish()
        link = nil
        isStreaming = false
        outbox.removeAll()
        held = nil
    }

    /// Drops the link and starts a new boot. `clearBuffer` loses everything not yet fetched.
    public func reboot(clearBuffer: Bool = false) {
        disconnect()
        bootID += 1
        if clearBuffer {
            buffer.removeAll()
            oldestID = nextID
        }
    }

    public func failNextConnects(_ count: Int) {
        failingConnects = count
    }

    public func setReachable(_ reachable: Bool) {
        isReachable = reachable
        if !reachable { disconnect() }
    }

    public func setOnAck(_ handler: (@Sendable (UInt32) -> Void)?) {
        onAck = handler
    }

    package var status: DeviceStatus {
        DeviceStatus(bootID: bootID, oldest: oldestID, next: nextID)
    }

    /// Encoded records currently in the ring buffer, oldest first.
    package var storedRecords: [Data] {
        (oldestID..<nextID).compactMap { buffer[$0] }
    }

    func connect() throws -> SimulatedConnection {
        if failingConnects > 0 {
            failingConnects -= 1
            throw SyncError.connectionFailed
        }
        guard isReachable else { throw SyncError.connectionFailed }
        disconnect()
        packetsOnLink = 0
        let connection = SimulatedConnection(device: self)
        link = connection
        return connection
    }

    func close(_ connection: SimulatedConnection) {
        connection.finish()
        if connection === link { disconnect() }
    }

    // MARK: - Commands
    func receive(_ data: Data, from connection: SimulatedConnection) throws {
        guard connection === link else { throw SyncError.notConnected }
        switch try? Command.decode(data) {
        case let .start(from, window):
            sendCursor = max(from, oldestID)
            ackedThrough = sendCursor - 1
            self.window = UInt32(window)
            isStreaming = true
            // Go-back-N: whatever was still queued is about to be sent again.
            outbox = [Packet.status(status).encode()]
        case let .ack(through):
            ackLog.append(through)
            onAck?(through)
            guard !roll(faults.ackDropRate) else { return }
            ackedThrough = max(ackedThrough, min(through, nextID - 1))
        case nil:
            return
        }
        pump()
    }

    // MARK: - Sending
    private func pump() {
        guard !isDraining, link != nil, isStreaming else { return }
        isDraining = true
        Task { await drain() }
    }

    /// The only place packets leave the device. State is re-read after every delay, so
    /// commands that arrive meanwhile take effect on the next packet.
    private func drain() async {
        defer { isDraining = false }
        while let current = link, isStreaming {
            if outbox.isEmpty {
                guard let packets = nextRecord() else { return }
                outbox = packets
            }
            if faults.packetDelay > 0 {
                try? await Task.sleep(nanoseconds: UInt64(faults.packetDelay * 1_000_000_000))
                guard current === link, !outbox.isEmpty else { continue }
            }
            transmit(outbox.removeFirst(), on: current)
        }
    }

    private func nextRecord() -> [Data]? {
        sendCursor = max(sendCursor, oldestID)
        guard sendCursor < nextID, sendCursor <= ackedThrough + window, let bytes = buffer[sendCursor] else {
            return nil
        }
        let packets = Packet.fragments(recordID: sendCursor, bytes: bytes, maxPacketSize: mtu)
        sentCounts[sendCursor, default: 0] += 1
        sendCursor += 1
        return packets
    }

    // MARK: - Faults
    private func transmit(_ packet: Data, on connection: SimulatedConnection) {
        packetsOnLink += 1
        if let limit = faults.disconnectAfterPackets, packetsOnLink > limit {
            return disconnect()
        }
        if roll(faults.garbageRate) {
            let length = Int.random(in: 1...max(1, mtu), using: &faultRandom)
            connection.deliver(Data((0..<length).map { _ in UInt8.random(in: .min ... .max, using: &faultRandom) }))
        }
        if roll(faults.dropRate) { return }

        let copies = roll(faults.duplicateRate) ? 2 : 1
        for _ in 0..<copies {
            var bytes = packet
            if roll(faults.corruptRate) {
                let index = Int.random(in: bytes.indices, using: &faultRandom)
                bytes[index] ^= UInt8.random(in: 1 ... .max, using: &faultRandom)
            }
            if held == nil, roll(faults.reorderRate) {
                held = bytes
                continue
            }
            connection.deliver(bytes)
            if let late = held {
                held = nil
                connection.deliver(late)
            }
        }
    }

    private func roll(_ rate: Double) -> Bool {
        rate > 0 && Double.random(in: 0..<1, using: &faultRandom) < rate
    }
}
