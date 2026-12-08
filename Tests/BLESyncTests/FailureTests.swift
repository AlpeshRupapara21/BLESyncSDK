import BLESyncSimulator
import XCTest
@testable import BLESync

final class FailureTests: SyncTestCase {
    func testCrashDuringWriteIsRecoveredWithoutLossOrDuplicates() async throws {
        let device = await device(records: 50)
        var expected: UInt32 = 50

        for written in [1, 7, 8, 9, 30] {
            var client: BLESyncClient? = try client(for: device)
            var events = try await start(client!, with: device)
            try await events.waitFor(.caughtUp(lastRecordID: expected))
            await client!.stop()

            let journal = await client!.journal
            journal.crashNextWrite(after: written)
            await device.generate(count: 40)
            try await client!.startSync(with: device.id)
            try await events.waitFor(.failed(.storageFailure("journal write failed")))

            let acked = await device.ackLog.max()
            XCTAssertEqual(acked, expected, "the torn record must not be ACKed")
            client = nil

            client = try self.client(for: device)
            let torn = await client!.journal.recoveredTornBytes
            XCTAssertEqual(torn, UInt64(written))
            events = try await start(client!, with: device)
            expected += 40
            try await events.waitFor(.caughtUp(lastRecordID: expected))
            await client!.stop()
            XCTAssertIDs(onDisk(), [1...expected])
        }
    }

    func testMemoryStaysBoundedWithAnIdleThenSlowConsumer() async throws {
        let faults = FaultPlan(duplicateRate: 0.1, reorderRate: 0.2)
        let device = await device(records: 5000, faults: faults)
        let configuration = configuration()
        let client = try client(for: device, configuration)
        let events = try await start(client, with: device)
        try await events.waitFor(.caughtUp(lastRecordID: 5000), timeout: 90)
        await client.stop()

        let stats = await client.stats
        let largestRecord = 19 + 64 + 4
        XCTAssertGreaterThan(stats.peakPartialRecords, 0)
        XCTAssertLessThanOrEqual(stats.peakReorderBuffer, configuration.window)
        XCTAssertLessThanOrEqual(stats.peakPartialRecords, configuration.window)
        XCTAssertLessThanOrEqual(stats.peakBufferedFragmentBytes, configuration.window * largestRecord)

        var next: UInt32 = 1
        for await record in client.records() {
            XCTAssertEqual(record.id, next)
            if record.id.isMultiple(of: 250) { try await Task.sleep(nanoseconds: 2_000_000) }
            if record.id == 5000 { break }
            next += 1
        }
        XCTAssertEqual(next, 5000)
    }

    func testGarbageOnlyStreamEndsInGaveUp() async throws {
        let device = await device(records: 100, faults: FaultPlan(dropRate: 1, garbageRate: 1))
        var configuration = configuration()
        configuration.maxStallRetries = 2
        configuration.reconnect.maxAttempts = 3
        let client = try client(for: device, configuration)
        let events = try await start(client, with: device)

        try await events.waitFor(.gaveUp)

        let stats = await client.stats
        XCTAssertGreaterThan(stats.malformedPackets, 0)
        XCTAssertEqual(events.all.filter { $0 == .connected }.count, 3)
        XCTAssertEqual(onDisk(), [])
    }

    func testLinkSlowerThanTheStallTimeoutStillMakesProgress() async throws {
        let device = await device(records: 5, faults: FaultPlan(packetDelay: 0.05))
        var configuration = configuration()
        configuration.stallTimeout = 0.02
        let client = try client(for: device, configuration)
        let events = try await start(client, with: device)

        try await events.waitFor(.caughtUp(lastRecordID: 5))
        await client.stop()

        XCTAssertIDs(onDisk(), [1...5])
    }

    func testDeviceWithALowerRecordCounterStopsSync() async throws {
        try await syncThenSwapDevice(replacementRecords: 10, rebootsBeforeSwap: 0)
    }

    func testDeviceWithAnOlderBootIDStopsSync() async throws {
        try await syncThenSwapDevice(replacementRecords: 80, rebootsBeforeSwap: 2)
    }

    private func syncThenSwapDevice(replacementRecords: Int, rebootsBeforeSwap: Int) async throws {
        let original = await device(records: 0)
        for _ in 0..<rebootsBeforeSwap { await original.reboot() }
        await original.generate(count: 50)
        var client: BLESyncClient? = try client(for: original)
        var events = try await start(client!, with: original)
        try await events.waitFor(.caughtUp(lastRecordID: 50))
        await client!.stop()
        client = nil

        let wiped = await device(records: replacementRecords, seed: 43)
        client = try self.client(for: wiped)
        events = try await start(client!, with: wiped)

        try await events.waitFor(.failed(.deviceSequenceReset))
        XCTAssertIDs(onDisk(), [1...50])
    }

    func testStopThenStartAgainResumesWithoutDuplicates() async throws {
        let device = await device(records: 200, faults: FaultPlan(packetDelay: 0.001))
        let client = try client(for: device)
        let events = try await start(client, with: device)
        try await eventually("some records") { client.lastSyncedRecordID >= 20 }
        await client.stop()

        XCTAssertLessThan(client.lastSyncedRecordID, 200)
        let stillSyncing = await client.isSyncing
        XCTAssertFalse(stillSyncing)

        try await client.startSync(with: device.id)
        try await events.waitFor(.caughtUp(lastRecordID: 200), timeout: 60)
        await client.stop()
        XCTAssertIDs(onDisk(), [1...200])
    }

    func testStartingTwiceThrows() async throws {
        let device = await device(records: 10)
        let client = try client(for: device)
        try await client.startSync(with: device.id)

        do {
            try await client.startSync(with: device.id)
            XCTFail("second start should throw")
        } catch {
            XCTAssertEqual(error as? SyncError, .alreadySyncing)
        }
        await client.stop()
    }

    func testReleasingTheClientMidSyncStopsEverything() async throws {
        let device = await device(records: 2000, faults: FaultPlan(packetDelay: 0.001))
        var client: BLESyncClient? = try client(for: device)
        let released = Weak(client: client)
        try await client!.startSync(with: device.id)
        try await eventually("first records") { client!.lastSyncedRecordID > 0 }
        let records = client!.records()
        let consumer = Task {
            for await _ in records {}
        }

        client = nil

        try await eventually("client to deallocate") { released.client == nil }
        try await eventually("link to close") { await !device.isConnected }
        await consumer.value
        let acks = await device.ackLog.count
        try await Task.sleep(nanoseconds: 100_000_000)
        let later = await device.ackLog.count
        XCTAssertEqual(acks, later)
    }

    func testRetriesUntilTheDeviceAccepts() async throws {
        let device = await device(records: 20)
        await device.failNextConnects(3)
        let client = try client(for: device)
        let events = try await start(client, with: device)

        try await events.waitFor(.caughtUp(lastRecordID: 20))
        await client.stop()

        XCTAssertTrue(events.all.contains(.connecting(attempt: 4)))
        XCTAssertEqual(events.all.filter { $0 == .connected }.count, 1)
    }

    func testGivesUpAfterMaxAttemptsAndCanBeRestarted() async throws {
        let device = await device(records: 20)
        await device.setReachable(false)
        var configuration = configuration()
        configuration.reconnect.maxAttempts = 2
        let client = try client(for: device, configuration)
        let events = try await start(client, with: device)

        try await events.waitFor(.gaveUp)
        XCTAssertEqual(events.all, [.connecting(attempt: 1), .connecting(attempt: 2), .gaveUp])
        let stillSyncing = await client.isSyncing
        XCTAssertFalse(stillSyncing)

        await device.setReachable(true)
        try await client.startSync(with: device.id)
        try await events.waitFor(.caughtUp(lastRecordID: 20))
        await client.stop()
    }

    func testDiscoverFindsTheDeviceOnlyWhileItIsReachable() async throws {
        let device = await device(records: 0)
        let client = try client(for: device)

        let visible = try await client.discover(timeout: 0.01)
        XCTAssertEqual(visible.map(\.id), [device.id])
        XCTAssertEqual(DeviceID(storedValue: device.id.storedValue), device.id)

        await device.setReachable(false)
        let hidden = try await client.discover(timeout: 0.01)
        XCTAssertEqual(hidden, [])
    }

    func testLogsContainNoHealthDataOrDeviceIdentifiers() async throws {
        let log = CapturingLog()
        let faults = FaultPlan(
            dropRate: 0.1, duplicateRate: 0.1, reorderRate: 0.1, corruptRate: 0.1, garbageRate: 0.1,
            ackDropRate: 0.1, disconnectAfterPackets: 300
        )
        let device = await device(records: 150, capacity: 120, faults: faults)
        var configuration = configuration()
        configuration.logHandler = log
        let client = try client(for: device, configuration)
        let events = try await start(client, with: device)
        try await events.waitFor(.caughtUp(lastRecordID: 150), timeout: 60)
        await device.reboot()
        try await events.waitFor(.deviceRebooted(bootID: 2))
        await client.stop()

        let lines = log.lines
        XCTAssertGreaterThan(lines.count, 5)
        let identifier = device.id.storedValue.lowercased()
        let secrets = onDisk().flatMap { record -> [String] in
            let hex = record.payload.map { String(format: "%02x", $0) }.joined()
            return [
                String(record.timestampMillis),
                String(record.timestampMillis / 1000),
                String(hex.prefix(8)),
                record.payload.base64EncodedString(),
            ]
        } + [identifier, identifier.replacingOccurrences(of: "-", with: "")]
        let rawPrefixes = onDisk().map { $0.payload.prefix(4) }

        for line in lines {
            let text = line.lowercased()
            XCTAssertNil(secrets.first { text.contains($0.lowercased()) }, line)
            XCTAssertNil(rawPrefixes.first { Data(line.utf8).range(of: $0) != nil }, line)
        }
    }
}

private struct Weak {
    weak var client: BLESyncClient?
}

private final class CapturingLog: SyncLogHandler, @unchecked Sendable {
    private let lock = NSLock()
    private var captured: [String] = []

    var lines: [String] { lock.sync { captured } }

    func log(_ level: SyncLogLevel, _ message: String, metadata: [String: String]) {
        lock.sync { captured.append("\(level) \(message) \(metadata)") }
    }
}
