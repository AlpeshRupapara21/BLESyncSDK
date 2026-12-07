import Foundation

package enum JournalError: Error, Equatable {
    case closed
    case io(String)
    /// Only produced by the test hook `crashAfterBytes`.
    case simulatedCrash
}

/// Append-only, fsync'd log of synced records.
///
/// Each entry on disk:
///
///     length:u32  crc32:u32  body[length]
///     body = kind:u8 + (record bytes | gapFrom:u32 gapTo:u32)
///
/// The journal is the single source of truth for the sync cursor: the last entry
/// tells us where to resume, so there's no second "cursor file" that could
/// disagree with the data after a crash.
///
/// If the app dies halfway through a write we end up with a torn tail. On open we
/// walk the file, stop at the first entry that's short or fails its CRC, and
/// truncate there. That record was never ACKed (we ACK only after `append`
/// returns), so the device still has it and will send it again.
package final class RecordJournal: @unchecked Sendable {
    package enum Entry: Equatable {
        case record(SyncRecord)
        case gap(ClosedRange<UInt32>)
    }

    static let fileName = "records.journal"
    static let maxEntrySize: UInt32 = 1 << 20

    package let url: URL

    private let lock = NSLock()
    private var handle: FileHandle?
    private var size: UInt64 = 0
    private var cursor: UInt32 = 0
    private var bootID: UInt32?
    private var waiters: [Int: CheckedContinuation<Bool, Never>] = [:]
    private var nextWaiterID = 0

    /// Test hook: on the next append write only this many bytes, then "crash".
    package var crashAfterBytes: Int? {
        get { lock.sync { _crashAfterBytes } }
        set { lock.sync { _crashAfterBytes = newValue } }
    }
    private var _crashAfterBytes: Int?

    /// Bytes dropped from a torn tail when the journal was opened.
    package private(set) var recoveredTornBytes: UInt64 = 0

    package init(directory: URL) throws {
        let fm = FileManager.default
        try fm.createDirectory(at: directory, withIntermediateDirectories: true)
        url = directory.appendingPathComponent(Self.fileName)

        if !fm.fileExists(atPath: url.path) {
            var attributes: [FileAttributeKey: Any] = [:]
            #if os(iOS)
            // BLE sync usually runs in the background, possibly while locked.
            attributes[.protectionKey] = FileProtectionType.completeUntilFirstUserAuthentication
            #endif
            guard fm.createFile(atPath: url.path, contents: nil, attributes: attributes) else {
                throw JournalError.io("cannot create journal")
            }
        }

        do {
            let h = try FileHandle(forUpdating: url)
            let fileSize = try h.seekToEnd()
            let reader = JournalReader(handle: h, ownsHandle: false)
            var offset: UInt64 = 0
            // A read error must fail the open, not pass for a torn tail and truncate.
            while let found = try reader.entry(at: offset, limit: fileSize) {
                apply(found.0)
                offset = found.1
            }
            if offset < fileSize {
                recoveredTornBytes = fileSize - offset
                try h.truncate(atOffset: offset)
                try h.synchronize()
            }
            size = offset
            handle = h
        } catch let error as JournalError {
            throw error
        } catch {
            throw JournalError.io(String(describing: error))
        }
    }

    deinit {
        try? handle?.close()
    }

    /// Highest record id covered by the journal (records and gaps). 0 = empty.
    package var lastRecordID: UInt32 { lock.sync { cursor } }
    package var lastBootID: UInt32? { lock.sync { bootID } }
    package var committedSize: UInt64 { lock.sync { size } }

    /// Durably appends the record. When this returns, the record survives a crash.
    package func append(_ record: SyncRecord) throws {
        try write(kind: 1, body: RecordCodec.encode(record), entry: .record(record))
    }

    /// Remembers that a range of ids is gone for good, so we don't report it again
    /// after a restart.
    package func appendGap(_ range: ClosedRange<UInt32>) throws {
        var body = Data()
        body.appendLE(range.lowerBound)
        body.appendLE(range.upperBound)
        try write(kind: 2, body: body, entry: .gap(range))
    }

    package func close() {
        let pending: [CheckedContinuation<Bool, Never>] = lock.sync {
            try? handle?.close()
            handle = nil
            defer { waiters.removeAll() }
            return Array(waiters.values)
        }
        pending.forEach { $0.resume(returning: false) }
    }

    /// Every gap marker on disk, oldest first.
    package func gaps() -> [ClosedRange<UInt32>] {
        guard let reader = try? makeReader() else { return [] }
        let limit = committedSize
        var offset: UInt64 = 0
        var gaps: [ClosedRange<UInt32>] = []
        while let found = try? reader.entry(at: offset, limit: limit) {
            if case .gap(let range) = found.0 { gaps.append(range) }
            offset = found.1
        }
        return gaps
    }

    package func makeReader() throws -> JournalReader {
        JournalReader(handle: try FileHandle(forReadingFrom: url))
    }

    /// Suspends until the journal grows past `offset`. Returns false if the journal
    /// was closed (or the task cancelled) and no more data is coming.
    package func waitForGrowth(beyond offset: UInt64) async -> Bool {
        let id: Int = lock.sync {
            nextWaiterID += 1
            return nextWaiterID
        }
        return await withTaskCancellationHandler {
            await withCheckedContinuation { (cont: CheckedContinuation<Bool, Never>) in
                lock.lock()
                if handle == nil || Task.isCancelled {
                    lock.unlock()
                    cont.resume(returning: false)
                } else if size > offset {
                    lock.unlock()
                    cont.resume(returning: true)
                } else {
                    waiters[id] = cont
                    lock.unlock()
                }
            }
        } onCancel: {
            let cont = lock.sync { waiters.removeValue(forKey: id) }
            cont?.resume(returning: false)
        }
    }

    // MARK: - Private

    private func write(kind: UInt8, body: Data, entry: Entry) throws {
        var payload = Data([kind])
        payload.append(body)
        var bytes = Data()
        bytes.appendLE(UInt32(payload.count))
        bytes.appendLE(CRC32.checksum(payload))
        bytes.append(payload)

        lock.lock()
        guard let h = handle else {
            lock.unlock()
            throw JournalError.closed
        }

        if let limit = _crashAfterBytes {
            _crashAfterBytes = nil
            try? h.seek(toOffset: size)
            try? h.write(contentsOf: bytes.prefix(limit))
            try? h.synchronize()
            try? h.close()
            handle = nil
            let pending = Array(waiters.values)
            waiters.removeAll()
            lock.unlock()
            pending.forEach { $0.resume(returning: false) }
            throw JournalError.simulatedCrash
        }

        do {
            // Always write at the committed end, so a previously failed partial
            // write gets overwritten instead of corrupting the log.
            try h.seek(toOffset: size)
            try h.write(contentsOf: bytes)
            try h.synchronize()
        } catch {
            lock.unlock()
            throw JournalError.io(String(describing: error))
        }

        size += UInt64(bytes.count)
        apply(entry)
        let pending = Array(waiters.values)
        waiters.removeAll()
        lock.unlock()

        pending.forEach { $0.resume(returning: true) }
    }

    private func apply(_ entry: Entry) {
        switch entry {
        case .record(let r):
            cursor = max(cursor, r.id)
            bootID = r.bootID
        case .gap(let range):
            cursor = max(cursor, range.upperBound)
        }
    }
}

/// Sequential reader with its own file handle, so readers never block the writer.
package final class JournalReader {
    private let handle: FileHandle
    private let ownsHandle: Bool

    init(handle: FileHandle, ownsHandle: Bool = true) {
        self.handle = handle
        self.ownsHandle = ownsHandle
    }

    deinit {
        if ownsHandle { try? handle.close() }
    }

    /// Decodes the entry at `offset`, or nil if it's incomplete or corrupt.
    package func entry(at offset: UInt64, limit: UInt64) throws -> (RecordJournal.Entry, UInt64)? {
        // FileHandle reads are autoreleased; scanning a big journal would otherwise pile them up.
        try autoreleasepool {
            guard limit >= offset + 8 else { return nil }
            try handle.seek(toOffset: offset)
            guard let header = try handle.read(upToCount: 8), header.count == 8 else { return nil }
            var fields = ByteReader(header)
            let length = try fields.u32()
            let crc = try fields.u32()
            guard length > 0, length <= RecordJournal.maxEntrySize,
                  limit >= offset + 8 + UInt64(length) else { return nil }

            guard let payload = try handle.read(upToCount: Int(length)),
                  payload.count == Int(length),
                  CRC32.checksum(payload) == crc,
                  let entry = Self.decode(payload) else { return nil }
            return (entry, offset + 8 + UInt64(length))
        }
    }

    private static func decode(_ payload: Data) -> RecordJournal.Entry? {
        var body = ByteReader(payload)
        switch try? body.u8() {
        case 1:
            return (try? RecordCodec.decode(body.rest())).map { .record($0) }
        case 2:
            guard let from = try? body.u32(), let to = try? body.u32(), from <= to else { return nil }
            return .gap(from...to)
        default:
            return nil
        }
    }

    /// Reads up to `maxEntries` entries starting at `offset`.
    package func entries(from offset: UInt64, limit: UInt64, maxEntries: Int) -> (entries: [RecordJournal.Entry], end: UInt64) {
        var out: [RecordJournal.Entry] = []
        var cursor = offset
        while out.count < maxEntries, let found = try? entry(at: cursor, limit: limit) {
            out.append(found.0)
            cursor = found.1
        }
        return (out, cursor)
    }

    /// Convenience for tests and tooling: every record currently on disk.
    package static func allRecords(in directory: URL) -> [SyncRecord] {
        let url = directory.appendingPathComponent(RecordJournal.fileName)
        guard let h = try? FileHandle(forReadingFrom: url),
              let size = try? h.seekToEnd() else { return [] }
        let reader = JournalReader(handle: h)
        return reader.entries(from: 0, limit: size, maxEntries: .max).entries.compactMap {
            if case .record(let r) = $0 { return r }
            return nil
        }
    }
}

extension NSLock {
    /// `withLock` only exists from iOS 16, we support 15.
    @inline(__always)
    func sync<T>(_ body: () throws -> T) rethrows -> T {
        lock()
        defer { unlock() }
        return try body()
    }
}
