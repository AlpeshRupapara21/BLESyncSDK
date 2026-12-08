import Foundation

/// Stored records in id order. Pull-based: a record is read from disk only when you ask, so a
/// slow consumer lags behind on disk instead of buffering in memory.
///
/// Waits for new records while the client is alive; break out or cancel the task to stop.
public struct SyncedRecords: AsyncSequence, Sendable {
    public typealias Element = SyncRecord

    let journal: RecordJournal
    let afterID: UInt32

    public func makeAsyncIterator() -> AsyncIterator {
        AsyncIterator(journal: journal, reader: try? journal.makeReader(), afterID: afterID)
    }

    public struct AsyncIterator: AsyncIteratorProtocol {
        let journal: RecordJournal
        let reader: JournalReader?
        let afterID: UInt32

        public mutating func next() async -> SyncRecord? {
            guard let reader else { return nil }
            while !Task.isCancelled {
                let committed = journal.committedSize
                if let entry = try? reader.next(limit: committed) {
                    if case .record(let record) = entry, record.id > afterID { return record }
                } else {
                    // Committed bytes that won't decode would otherwise be retried forever.
                    guard reader.offset >= committed, await journal.waitForGrowth(beyond: reader.offset) else {
                        return nil
                    }
                }
            }
            return nil
        }
    }
}
