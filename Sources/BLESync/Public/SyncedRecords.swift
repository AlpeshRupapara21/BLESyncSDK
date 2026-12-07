import Foundation

/// Stored records in id order. Pull-based: a page is read from disk only when you ask, so a
/// slow consumer lags behind on disk instead of buffering in memory.
///
/// Waits for new records while the client is alive; break out or cancel the task to stop.
public struct SyncedRecords: AsyncSequence, Sendable {
    public typealias Element = SyncRecord

    let journal: RecordJournal
    let afterID: UInt32
    var pageSize = 32

    public func makeAsyncIterator() -> AsyncIterator {
        AsyncIterator(journal: journal, afterID: afterID, pageSize: pageSize)
    }

    public struct AsyncIterator: AsyncIteratorProtocol {
        private let journal: RecordJournal
        private let reader: JournalReader?
        private let afterID: UInt32
        private let pageSize: Int
        private var offset: UInt64 = 0
        private var page: [SyncRecord] = []
        private var pageIndex = 0

        init(journal: RecordJournal, afterID: UInt32, pageSize: Int) {
            self.journal = journal
            self.reader = try? journal.makeReader()
            self.afterID = afterID
            self.pageSize = Swift.max(1, pageSize)
        }

        public mutating func next() async -> SyncRecord? {
            guard let reader else { return nil }

            while !Task.isCancelled {
                if pageIndex < page.count {
                    defer { pageIndex += 1 }
                    return page[pageIndex]
                }

                page.removeAll(keepingCapacity: true)
                pageIndex = 0

                let committed = journal.committedSize
                let (entries, end) = reader.entries(from: offset, limit: committed, maxEntries: pageSize)
                offset = end
                for case .record(let r) in entries where r.id > afterID {
                    page.append(r)
                }

                if entries.isEmpty {
                    // Committed bytes that won't decode would otherwise be retried forever.
                    guard offset >= committed, await journal.waitForGrowth(beyond: offset) else { return nil }
                }
            }
            return nil
        }
    }
}
