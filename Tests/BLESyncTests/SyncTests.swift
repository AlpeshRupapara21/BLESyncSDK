import BLESyncSimulator
import XCTest
@testable import BLESync

private let hostile = FaultPlan(
    dropRate: 0.1, duplicateRate: 0.1, reorderRate: 0.1, corruptRate: 0.05, garbageRate: 0.05, ackDropRate: 0.1
)

final class SyncTests: SyncTestCase {
    func testCleanLinkDeliversEveryRecordInOrder() async throws {
        let device = await device(records: 500)
        let client = try client(for: device)
        let events = try await start(client, with: device)

        let records = try await collect(500, from: client.records())
        try await events.waitFor(.caughtUp(lastRecordID: 500))
        await client.stop()

        XCTAssertIDs(records, [1...500])
        XCTAssertEqual(onDisk(), records)
        let stored = await device.storedRecords
        XCTAssertEqual(records.map(RecordCodec.encode), stored)
    }

    func testHostileLinkStillDeliversEveryRecordInOrder() async throws {
        let device = await device(records: 400, faults: hostile)
        let client = try client(for: device)
        let events = try await start(client, with: device)

        let records = try await collect(400, from: client.records(), timeout: 60)
        await client.stop()

        XCTAssertIDs(records, [1...400])
        XCTAssertEqual(onDisk(), records)
        let stored = await device.storedRecords
        XCTAssertEqual(records.map(RecordCodec.encode), stored)
        XCTAssertEqual(events.lost, [])
        let stats = await client.stats
        XCTAssertGreaterThan(stats.duplicatesDropped + stats.rejectedRecords + stats.malformedPackets, 0)
    }

    func testNeverACKsARecordThatIsNotOnDisk() async throws {
        let device = await device(records: 200, faults: hostile)
        let directory = directory!
        let unsaved = Violations()
        await device.setOnAck { through in
            if through > 0, !JournalReader.allRecords(in: directory).contains(where: { $0.id == through }) {
                unsaved.add(through)
            }
        }
        let client = try client(for: device)
        let events = try await start(client, with: device)
        try await events.waitFor(.caughtUp(lastRecordID: 200), timeout: 60)
        await client.stop()

        let acks = await device.ackLog
        XCTAssertFalse(acks.isEmpty)
        XCTAssertEqual(unsaved.ids, [])
    }

    func testResumesAfterRepeatedDisconnects() async throws {
        let device = await device(records: 300, faults: FaultPlan(disconnectAfterPackets: 150))
        let client = try client(for: device)
        let events = try await start(client, with: device)

        try await events.waitFor(.caughtUp(lastRecordID: 300))
        await client.stop()

        XCTAssertIDs(onDisk(), [1...300])
        XCTAssertGreaterThan(events.all.filter { $0 == .disconnected }.count, 3)
    }

    func testRebootWithPersistentBufferLosesNothing() async throws {
        let device = await device(records: 100)
        let client = try client(for: device)
        let events = try await start(client, with: device)
        try await events.waitFor(.caughtUp(lastRecordID: 100))

        await device.reboot()
        await device.generate(count: 100)
        try await events.waitFor(.deviceRebooted(bootID: 2))
        try await events.waitFor(.caughtUp(lastRecordID: 200))
        await client.stop()

        XCTAssertIDs(onDisk(), [1...200])
        XCTAssertEqual(onDisk().map(\.bootID), Array(repeating: 1, count: 100) + Array(repeating: 2, count: 100))
        XCTAssertEqual(events.lost, [])
    }

    func testRebootThatClearsTheBufferReportsTheLossOnce() async throws {
        let device = await device(records: 100)
        var client: BLESyncClient? = try client(for: device)
        var events = try await start(client!, with: device)
        try await events.waitFor(.caughtUp(lastRecordID: 100))
        await client!.stop()

        await device.generate(count: 50)
        await device.reboot(clearBuffer: true)
        await device.generate(count: 20)
        try await client!.startSync(with: device.id)
        try await events.waitFor(.caughtUp(lastRecordID: 170))
        await client!.stop()
        XCTAssertEqual(events.lost, [101...150])

        client = nil
        client = try self.client(for: device)
        events = try await start(client!, with: device)
        try await events.waitFor(.caughtUp(lastRecordID: 170))
        await client!.stop()

        XCTAssertEqual(events.lost, [])
        XCTAssertEqual(client!.lostRanges(), [101...150])
        XCTAssertEqual(try gapsOnDisk(), [101...150])
        XCTAssertIDs(onDisk(), [1...100, 151...170])
    }

    func testOverwrittenRingBufferIsReportedAndTheRestSynced() async throws {
        let device = await device(records: 350, capacity: 100)
        let client = try client(for: device)
        let events = try await start(client, with: device)

        try await events.waitFor(.caughtUp(lastRecordID: 350))
        let records = try await collect(100, from: client.records())
        await client.stop()

        XCTAssertEqual(events.lost, [1...250])
        XCTAssertEqual(try gapsOnDisk(), [1...250])
        XCTAssertIDs(records, [251...350])
    }

    func testRestartFetchesOnlyNewRecords() async throws {
        let device = await device(records: 100)
        var client: BLESyncClient? = try client(for: device)
        var events = try await start(client!, with: device)
        try await events.waitFor(.caughtUp(lastRecordID: 100))
        await client!.stop()
        client = nil

        let before = await device.sentCounts
        await device.generate(count: 25)
        client = try self.client(for: device)
        XCTAssertEqual(client!.lastSyncedRecordID, 100)
        events = try await start(client!, with: device)
        try await events.waitFor(.caughtUp(lastRecordID: 125))
        await client!.stop()

        let after = await device.sentCounts
        XCTAssertEqual(after.filter { $0.key <= 100 }, before)
        XCTAssertIDs(onDisk(), [1...125])
    }

    func testDelayedAndLossyLinkDeliversEveryRecordInOrder() async throws {
        let device = await device(records: 120, faults: FaultPlan(dropRate: 0.05, packetDelay: 0.002))
        let client = try client(for: device)
        _ = try await start(client, with: device)

        let records = try await collect(120, from: client.records(), timeout: 60)
        await client.stop()

        XCTAssertIDs(records, [1...120])
    }

    func testSameSeedGeneratesIdenticalRecords() async {
        let first = await device(records: 200, seed: 9).storedRecords
        let second = await device(records: 200, seed: 9).storedRecords
        let other = await device(records: 200, seed: 10).storedRecords

        XCTAssertEqual(first, second)
        XCTAssertNotEqual(first, other)
        XCTAssertNotEqual(
            first.map { try? RecordCodec.decode($0).payload },
            other.map { try? RecordCodec.decode($0).payload }
        )
    }

    func testSameSeedAndFaultsGiveTheSameResult() async throws {
        func run(_ name: String) async throws -> (records: [SyncRecord], lost: [ClosedRange<UInt32>]) {
            var configuration = configuration()
            configuration.storageDirectory = directory.appendingPathComponent(name)
            let device = await device(records: 200, seed: 5, capacity: 150, faults: hostile)
            let client = try client(for: device, configuration)
            let events = try await start(client, with: device)
            try await events.waitFor(.caughtUp(lastRecordID: 200), timeout: 60)
            await client.stop()
            return (JournalReader.allRecords(in: configuration.storageDirectory), events.lost)
        }

        let first = try await run("first")
        let second = try await run("second")

        XCTAssertEqual(first.records, second.records)
        XCTAssertEqual(first.lost, second.lost)
        XCTAssertEqual(first.lost, [1...50])
        XCTAssertIDs(first.records, [51...200])
    }
}

private final class Violations: @unchecked Sendable {
    private let lock = NSLock()
    private var found: [UInt32] = []

    func add(_ id: UInt32) { lock.sync { found.append(id) } }
    var ids: [UInt32] { lock.sync { found } }
}
