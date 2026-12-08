import BLESyncSimulator
import XCTest
@testable import BLESync

/// Feeds the engine an exact packet sequence.
final class EngineTests: SyncTestCase {
    func testRecordsAlreadyReceivedSurviveAnOverwrite() async throws {
        let (engine, events) = try engine()
        let link = ScriptedLink()
        link.deliver(status(oldest: 1, next: 10))
        for id: UInt32 in 2...4 { link.deliver(record(id)) }
        link.deliver(status(oldest: 6, next: 10))
        link.deliver(status(oldest: 6, next: 10))
        link.finish()

        _ = await engine.run(link)

        XCTAssertIDs(onDisk(), [2...4])
        XCTAssertEqual(try gapsOnDisk(), [1...1, 5...5])
        try await eventually("loss events") { events.lost == [1...1, 5...5] }
        XCTAssertEqual(link.sent.last { if case .ack = $0 { return true } else { return false } }, .ack(through: 5))
    }

    func testRecordsHeldAcrossAReconnectSurviveAnOverwrite() async throws {
        let (engine, _) = try engine()
        let first = ScriptedLink()
        first.deliver(status(oldest: 1, next: 5))
        for id: UInt32 in 2...4 { first.deliver(record(id)) }
        first.finish()
        _ = await engine.run(first)

        let second = ScriptedLink()
        second.deliver(status(oldest: 5, next: 6))
        second.deliver(status(oldest: 5, next: 6))
        second.deliver(record(5))
        second.finish()
        _ = await engine.run(second)

        XCTAssertIDs(onDisk(), [2...5])
        XCTAssertEqual(try gapsOnDisk(), [1...1])
    }

    func testABurstOfRecordsSharesFsyncs() async throws {
        let journal = try RecordJournal(directory: directory)
        let (engine, _) = try engine(journal)
        let link = ScriptedLink()
        link.deliver(status(oldest: 1, next: 51))
        for id: UInt32 in 1...50 { link.deliver(record(id)) }
        link.finish()

        _ = await engine.run(link)

        XCTAssertIDs(onDisk(), [1...50])
        XCTAssertLessThan(journal.syncCount, 50)
        XCTAssertEqual(link.sent.last, .ack(through: 50))
    }

    func testAPartBatchIsStoredWhenTheLinkDrops() async throws {
        let (engine, _) = try engine()
        let link = ScriptedLink()
        link.deliver(status(oldest: 1, next: 100))
        for id: UInt32 in 1...3 { link.deliver(record(id)) }
        link.finish()

        _ = await engine.run(link)

        XCTAssertIDs(onDisk(), [1...3])
    }

    func testAPartBatchIsStoredWhenTheDeviceGoesQuiet() async throws {
        let (engine, _) = try engine(stallTimeout: 0.05)
        let link = ScriptedLink()
        link.deliver(status(oldest: 1, next: 100))
        for id: UInt32 in 1...3 { link.deliver(record(id)) }
        let session = Task { await engine.run(link) }

        try await eventually("ACK for the part batch") { link.sent.contains(.ack(through: 3)) }

        XCTAssertIDs(onDisk(), [1...3])
        link.finish()
        _ = await session.value
    }

    func testFirmwareWithFewRecordsInFlightDoesNotWaitForTheStallTimeout() async throws {
        var configuration = configuration()
        configuration.stallTimeout = 2
        let device = await device(records: 100)
        let transport = CappedWindowTransport(base: SimulatedTransport(device: device), window: 4)
        let client = try BLESyncClient(configuration: configuration, transport: transport)
        let events = try await start(client, with: device)

        try await events.waitFor(.caughtUp(lastRecordID: 100), timeout: 5)

        await client.stop()
        XCTAssertIDs(onDisk(), [1...100])
    }

    func testBackoffKeepsGrowingWhenTheLinkDropsRightAfterEveryStatus() async throws {
        var configuration = configuration()
        configuration.reconnect.initialDelay = 1
        configuration.reconnect.maxDelay = 100
        configuration.reconnect.jitter = 0
        let delays = Delays()
        let transport = FlappingTransport(status: status(oldest: 1, next: 1))
        let client = try BLESyncClient(configuration: configuration, transport: transport) { delay in
            // Park after the fifth connect.
            if delays.add(delay) == 5 { try await Task.sleep(nanoseconds: 60_000_000_000) }
        }

        try await client.startSync(with: DeviceID(UUID()))
        try await eventually("five reconnect delays") { delays.all.count == 5 }
        await client.stop()

        XCTAssertEqual(delays.all, [1, 2, 4, 8, 16])
    }

    private func engine(_ journal: RecordJournal? = nil, stallTimeout: TimeInterval = 60) throws -> (SyncEngine, Events) {
        var configuration = configuration()
        configuration.stallTimeout = stallTimeout
        var sink: AsyncStream<SyncEvent>.Continuation!
        let stream = AsyncStream<SyncEvent> { sink = $0 }
        let output = sink!
        let engine = SyncEngine(
            journal: try journal ?? RecordJournal(directory: directory), config: configuration, log: Log(handler: nil)
        ) { output.yield($0) }
        return (engine, Events(stream))
    }

    private func status(oldest: UInt32, next: UInt32) -> Data {
        Packet.status(DeviceStatus(bootID: 1, oldest: oldest, next: next)).encode()
    }

    private func record(_ id: UInt32) -> Data {
        let bytes = RecordCodec.encode(id: id, bootID: 1, timestampMillis: 1, type: .steps, payload: Data([9]))
        return Packet.fragment(Fragment(recordID: id, index: 0, count: 1, chunk: bytes)).encode()
    }
}

private final class ScriptedLink: BLEConnection, @unchecked Sendable {
    let incoming: AsyncStream<Data>
    private let sink: AsyncStream<Data>.Continuation
    private let lock = NSLock()
    private var commands: [Command] = []

    init() {
        var sink: AsyncStream<Data>.Continuation!
        incoming = AsyncStream { sink = $0 }
        self.sink = sink
    }

    var sent: [Command] { lock.sync { commands } }

    func deliver(_ packet: Data) { sink.yield(packet) }
    func finish() { sink.finish() }

    func send(_ data: Data) async throws {
        let command = try Command.decode(data)
        lock.sync { commands.append(command) }
    }

    func close() async { sink.finish() }
}

/// Firmware that keeps at most `window` records in flight, whatever START asks for.
private struct CappedWindowTransport: BLETransport {
    let base: SimulatedTransport
    let window: UInt8

    func discover(timeout: TimeInterval) async throws -> [DiscoveredDevice] { [] }

    func connect(to device: DeviceID) async throws -> any BLEConnection {
        CappedWindowLink(base: try await base.connect(to: device), window: window)
    }
}

private final class CappedWindowLink: BLEConnection {
    private let base: any BLEConnection
    private let window: UInt8

    init(base: any BLEConnection, window: UInt8) {
        self.base = base
        self.window = window
    }

    var incoming: AsyncStream<Data> { base.incoming }

    func send(_ data: Data) async throws {
        guard case .start(let from, _) = try Command.decode(data) else { return try await base.send(data) }
        try await base.send(Command.start(from: from, window: window).encode())
    }

    func close() async { await base.close() }
}

/// Every connection delivers one STATUS and drops.
private struct FlappingTransport: BLETransport {
    let status: Data

    func discover(timeout: TimeInterval) async throws -> [DiscoveredDevice] { [] }

    func connect(to device: DeviceID) async throws -> any BLEConnection {
        let link = ScriptedLink()
        link.deliver(status)
        link.finish()
        return link
    }
}

private final class Delays: @unchecked Sendable {
    private let lock = NSLock()
    private var recorded: [TimeInterval] = []

    var all: [TimeInterval] { lock.sync { recorded } }

    func add(_ delay: TimeInterval) -> Int {
        lock.sync {
            recorded.append(delay)
            return recorded.count
        }
    }
}
