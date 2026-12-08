import XCTest
@testable import BLESync

final class JournalTests: SyncTestCase {
    private var file: URL { directory.appendingPathComponent(RecordJournal.fileName) }

    func testReopenRestoresCursorAndBootID() throws {
        let journal = try RecordJournal(directory: directory)
        try journal.append(record(1))
        try journal.append(record(2, boot: 3))
        journal.close()

        let reopened = try RecordJournal(directory: directory)
        XCTAssertEqual(reopened.lastRecordID, 2)
        XCTAssertEqual(reopened.lastBootID, 3)
        XCTAssertEqual(reopened.recoveredTornBytes, 0)
    }

    func testTornTailIsTruncatedWhereverTheWriteStopped() throws {
        let journal = try RecordJournal(directory: directory)
        try journal.append(record(1))
        let intact = Int(journal.committedSize)
        try journal.append(record(2))
        journal.close()
        let full = try Data(contentsOf: file)

        for length in (intact + 1)..<full.count {
            try full.prefix(length).write(to: file)
            let reopened = try RecordJournal(directory: directory)
            XCTAssertEqual(reopened.lastRecordID, 1, "cut at \(length)")
            XCTAssertEqual(reopened.recoveredTornBytes, UInt64(length - intact))
            try reopened.append(record(2))
            reopened.close()
            XCTAssertIDs(onDisk(), [1...2])
        }
    }

    func testBytesLeftByAFailedWriteDoNotResurface() throws {
        let journal = try RecordJournal(directory: directory)
        try journal.append(record(1))
        // A batch that failed part way can leave whole entries past the committed end.
        let entry = try Data(contentsOf: file)
        let handle = try FileHandle(forWritingTo: file)
        try handle.seekToEnd()
        try handle.write(contentsOf: entry + entry)
        try handle.close()

        try journal.append(record(2))

        XCTAssertIDs(onDisk(), [1...2])
    }

    func testGapMarkerSurvivesReopen() throws {
        let journal = try RecordJournal(directory: directory)
        try journal.append(record(1))
        try journal.appendGap(2...9)
        journal.close()

        XCTAssertEqual(try RecordJournal(directory: directory).lastRecordID, 9)
        XCTAssertEqual(try gapsOnDisk(), [2...9])
    }

    func testRecordsSkipGapsAndStartAfterTheGivenID() async throws {
        let journal = try RecordJournal(directory: directory)
        for id: UInt32 in 1...40 { try journal.append(record(id)) }
        try journal.appendGap(41...50)
        try journal.append(record(51))

        let records = try await collect(21, from: SyncedRecords(journal: journal, afterID: 20))
        XCTAssertIDs(records, [21...40, 51...51])
    }

    func testRecordsSequenceEndsWhenJournalCloses() async throws {
        let journal = try RecordJournal(directory: directory)
        try journal.append(record(1))
        let consumer = Task {
            var count = 0
            for await _ in SyncedRecords(journal: journal, afterID: 0) { count += 1 }
            return count
        }
        try await Task.sleep(nanoseconds: 20_000_000)
        journal.close()

        let count = await consumer.value
        XCTAssertEqual(count, 1)
    }

    func testBackoffDoublesUpToTheCap() {
        var policy = ReconnectPolicy()
        policy.initialDelay = 1
        policy.maxDelay = 10
        policy.jitter = 0

        let delays = (1...6).map { Backoff.delay(attempt: $0, policy: policy, unitRandom: 0.9) }
        XCTAssertEqual(delays, [1, 2, 4, 8, 10, 10])
        XCTAssertEqual(Backoff.delay(attempt: 10_000, policy: policy, unitRandom: 0), 10)
    }

    func testBackoffJitterIsBoundedAndRepeatable() {
        var policy = ReconnectPolicy()
        policy.initialDelay = 1
        policy.jitter = 0.25

        func delays(seed: UInt64) -> [TimeInterval] {
            var random = SeededGenerator(seed: seed)
            return (0..<100).map { _ in
                Backoff.delay(attempt: 1, policy: policy, unitRandom: .random(in: 0..<1, using: &random))
            }
        }

        XCTAssertTrue(delays(seed: 1).allSatisfy { $0 > 0.75 && $0 <= 1 })
        XCTAssertEqual(delays(seed: 1), delays(seed: 1))
        XCTAssertNotEqual(delays(seed: 1), delays(seed: 2))
    }

    private func record(_ id: UInt32, boot: UInt32 = 1) -> SyncRecord {
        let bytes = RecordCodec.encode(id: id, bootID: boot, timestampMillis: UInt64(id), type: .steps,
                                       payload: Data(repeating: UInt8(truncatingIfNeeded: id), count: 12))
        return try! RecordCodec.decode(bytes)
    }
}
