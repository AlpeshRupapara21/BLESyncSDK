import BLESyncSimulator
import XCTest
@testable import BLESync

struct TimedOut: Error {}

class SyncTestCase: XCTestCase {
    var directory: URL!

    override func setUpWithError() throws {
        directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("blesync-tests-\(UUID().uuidString)")
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
    }

    override func tearDownWithError() throws {
        try FileManager.default.removeItem(at: directory)
    }

    func configuration() -> SyncConfiguration {
        var configuration = SyncConfiguration(storageDirectory: directory)
        configuration.stallTimeout = 0.05
        configuration.reconnect.initialDelay = 0.01
        configuration.reconnect.maxDelay = 0.05
        configuration.logHandler = nil
        return configuration
    }

    func device(
        records: Int, seed: UInt64 = 42, capacity: Int = 10_000, faults: FaultPlan = .none
    ) async -> SimulatedDevice {
        let device = SimulatedDevice(seed: seed, bufferCapacity: capacity, faults: faults)
        await device.generate(count: records)
        return device
    }

    func client(for device: SimulatedDevice, _ configuration: SyncConfiguration? = nil) throws -> BLESyncClient {
        try BLESyncClient(
            configuration: configuration ?? self.configuration(), simulating: device,
            sleep: { _ in try await Task.sleep(nanoseconds: 1_000_000) }
        )
    }

    func start(_ client: BLESyncClient, with device: SimulatedDevice) async throws -> Events {
        let events = Events(client.events)
        try await client.startSync(with: device.id)
        return events
    }

    func onDisk() -> [SyncRecord] {
        recordsOnDisk(in: directory)
    }

    func gapsOnDisk() throws -> [ClosedRange<UInt32>] {
        try entriesOnDisk(in: directory).compactMap {
            if case .gap(let range) = $0 { return range }
            return nil
        }
    }

    func collect(
        _ count: Int, from records: SyncedRecords, timeout: TimeInterval = 20,
        file: StaticString = #filePath, line: UInt = #line
    ) async throws -> [SyncRecord] {
        let reader = Task {
            var out: [SyncRecord] = []
            for await record in records {
                out.append(record)
                if out.count == count { break }
            }
            return out
        }
        let timer = Task {
            try await Task.sleep(nanoseconds: UInt64(timeout * 1_000_000_000))
            reader.cancel()
        }
        defer { timer.cancel() }
        let out = await reader.value
        guard out.count == count else {
            XCTFail("got \(out.count) of \(count) records", file: file, line: line)
            throw TimedOut()
        }
        return out
    }
}

extension RecordJournal {
    func append(_ record: SyncRecord) throws { try append([.record(record)]) }
    func appendGap(_ range: ClosedRange<UInt32>) throws { try append([.gap(range)]) }
}

extension JournalReader {
    func entries(limit: UInt64) -> [RecordJournal.Entry] {
        var out: [RecordJournal.Entry] = []
        while let entry = try? next(limit: limit) { out.append(entry) }
        return out
    }
}

/// Reads the journal file directly, without opening it for writing.
func entriesOnDisk(in directory: URL) throws -> [RecordJournal.Entry] {
    let handle = try FileHandle(forReadingFrom: directory.appendingPathComponent(RecordJournal.fileName))
    let size = try handle.seekToEnd()
    return JournalReader(handle: handle).entries(limit: size)
}

func recordsOnDisk(in directory: URL) -> [SyncRecord] {
    ((try? entriesOnDisk(in: directory)) ?? []).compactMap {
        if case .record(let record) = $0 { return record }
        return nil
    }
}

func eventually(
    _ what: @autoclosure () -> String, timeout: TimeInterval = 20, file: StaticString = #filePath, line: UInt = #line,
    _ condition: () async -> Bool
) async throws {
    let deadline = Date().addingTimeInterval(timeout)
    while !(await condition()) {
        guard Date() < deadline else {
            XCTFail("timed out waiting for \(what())", file: file, line: line)
            throw TimedOut()
        }
        try await Task.sleep(nanoseconds: 2_000_000)
    }
}

/// Drains a client's event stream so tests can wait on it and inspect it afterwards.
final class Events: @unchecked Sendable {
    private let lock = NSLock()
    private var seen: [SyncEvent] = []

    init(_ stream: AsyncStream<SyncEvent>) {
        Task {
            for await event in stream {
                lock.sync { seen.append(event) }
            }
        }
    }

    var all: [SyncEvent] { lock.sync { seen } }

    var lost: [ClosedRange<UInt32>] {
        all.compactMap {
            if case .recordsLost(let range) = $0 { return range }
            return nil
        }
    }

    func waitFor(
        _ event: SyncEvent, timeout: TimeInterval = 20, file: StaticString = #filePath, line: UInt = #line
    ) async throws {
        try await eventually("\(event), saw \(all.suffix(8))", timeout: timeout, file: file, line: line) {
            all.contains(event)
        }
    }
}

func XCTAssertIDs(
    _ records: [SyncRecord], _ ids: [ClosedRange<UInt32>], file: StaticString = #filePath, line: UInt = #line
) {
    XCTAssertEqual(records.map(\.id), ids.flatMap { Array($0) }, file: file, line: line)
}
