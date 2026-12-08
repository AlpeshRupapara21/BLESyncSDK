import Foundation

struct JournalClosed: Error {}

/// Append-only, fsync'd log of records and gap markers, each stored as
/// `length:u32 crc32:u32 kind:u8 body`. It is also the sync cursor, so there is no second
/// file to disagree with it after a crash. A torn tail is cut off on open; that record was
/// never ACKed, so the device sends it again.
final class RecordJournal: @unchecked Sendable {
    enum Entry {
        case record(SyncRecord)
        case gap(ClosedRange<UInt32>)
    }

    private typealias Waiter = CheckedContinuation<Bool, Never>

    static let fileName = "records.journal"

    private let url: URL
    private let lock = NSLock()
    private var handle: FileHandle?
    private var size: UInt64 = 0
    private var cursor: UInt32 = 0
    private var bootID: UInt32?
    private var waiters: [UUID: Waiter] = [:]

    private var crashAfterBytes: Int?

    private(set) var recoveredTornBytes: UInt64 = 0
    private(set) var syncCount = 0

    init(directory: URL) throws {
        let files = FileManager.default
        try files.createDirectory(at: directory, withIntermediateDirectories: true)
        url = directory.appendingPathComponent(Self.fileName)

        if !files.fileExists(atPath: url.path) {
            var attributes: [FileAttributeKey: Any] = [:]
            #if os(iOS)
            // BLE sync usually runs in the background, possibly while locked.
            attributes[.protectionKey] = FileProtectionType.completeUntilFirstUserAuthentication
            #endif
            files.createFile(atPath: url.path, contents: nil, attributes: attributes)
        }

        let writer = try FileHandle(forUpdating: url)
        let fileSize = try writer.seekToEnd()
        let reader = try makeReader()
        // A read error must fail the open, not pass for a torn tail and truncate.
        while let entry = try reader.next(limit: fileSize) {
            apply(entry)
        }
        size = reader.offset
        if size < fileSize {
            recoveredTornBytes = fileSize - size
            try writer.truncate(atOffset: size)
            try writer.synchronize()
        }
        handle = writer
    }

    /// Test hook: the next append writes only this many bytes, then "crashes".
    func crashNextWrite(after bytes: Int) {
        lock.sync { crashAfterBytes = bytes }
    }

    /// Highest record id covered by the journal (records and gaps). 0 = empty.
    var lastRecordID: UInt32 { lock.sync { cursor } }
    var lastBootID: UInt32? { lock.sync { bootID } }
    var committedSize: UInt64 { lock.sync { size } }

    // MARK: - Writing
    /// Durably appends the entries with one fsync. When this returns, they survive a crash.
    func append(_ entries: [Entry]) throws {
        var bytes = Data()
        for entry in entries {
            let payload = switch entry {
            case .record(let record): Data([1]) + RecordCodec.encode(record)
            // A gap is remembered so the same loss isn't reported again after a restart.
            case .gap(let range): Data(tag: 2, range.lowerBound, range.upperBound)
            }
            bytes.appendLE(UInt32(payload.count))
            bytes.appendLE(CRC32.checksum(payload))
            bytes.append(payload)
        }

        // If the app dies mid-batch, the scan on open keeps the intact prefix and cuts the torn
        // tail. None of the batch was ACKed, so the device resends what is missing and anything
        // already stored is dropped as a duplicate.
        let woken = try lock.sync { () -> [Waiter]? in
            guard let handle else { throw JournalClosed() }
            // Cut back to the committed end first. A failed batch can leave whole entries behind,
            // and a shorter write over them would not hide the rest.
            try handle.truncate(atOffset: size)
            if let torn = crashAfterBytes {
                crashAfterBytes = nil
                try handle.write(contentsOf: bytes.prefix(torn))
                try handle.synchronize()
                return nil
            }
            try handle.write(contentsOf: bytes)
            try handle.synchronize()
            syncCount += 1
            size += UInt64(bytes.count)
            entries.forEach(apply)
            return takeWaiters()
        }
        guard let woken else {
            close()
            throw JournalClosed()
        }
        woken.forEach { $0.resume(returning: true) }
    }

    func close() {
        let woken = lock.sync {
            try? handle?.close()
            handle = nil
            return takeWaiters()
        }
        woken.forEach { $0.resume(returning: false) }
    }

    // MARK: - Reading
    func gaps() -> [ClosedRange<UInt32>] {
        guard let reader = try? makeReader() else { return [] }
        let limit = committedSize
        var gaps: [ClosedRange<UInt32>] = []
        while let entry = try? reader.next(limit: limit) {
            if case .gap(let range) = entry { gaps.append(range) }
        }
        return gaps
    }

    func makeReader() throws -> JournalReader {
        JournalReader(handle: try FileHandle(forReadingFrom: url))
    }

    // MARK: - Waiters
    /// Suspends until the journal grows past `offset`. Returns false if the journal
    /// was closed (or the task cancelled) and no more data is coming.
    func waitForGrowth(beyond offset: UInt64) async -> Bool {
        let id = UUID()
        return await withTaskCancellationHandler {
            await withCheckedContinuation { continuation in
                let answer: Bool? = lock.sync {
                    if handle == nil || Task.isCancelled { return false }
                    if size > offset { return true }
                    waiters[id] = continuation
                    return nil
                }
                if let answer { continuation.resume(returning: answer) }
            }
        } onCancel: {
            let waiter = lock.sync { waiters.removeValue(forKey: id) }
            waiter?.resume(returning: false)
        }
    }

    /// Call with the lock held, resume after releasing it: the cancellation handler takes the
    /// same lock, so resuming under it can deadlock.
    private func takeWaiters() -> [Waiter] {
        defer { waiters.removeAll() }
        return Array(waiters.values)
    }

    // MARK: - Cursor
    private func apply(_ entry: Entry) {
        switch entry {
        case .record(let record):
            cursor = max(cursor, record.id)
            bootID = record.bootID
        case .gap(let range):
            cursor = max(cursor, range.upperBound)
        }
    }
}

// MARK: - JournalReader
/// Sequential reader with its own file handle, so readers never block the writer.
final class JournalReader {
    private let handle: FileHandle
    private(set) var offset: UInt64 = 0

    init(handle: FileHandle) {
        self.handle = handle
    }

    /// Decodes the entry at `offset` and moves past it. Returns nil, without moving, if there
    /// is no complete and intact entry before `limit`.
    func next(limit: UInt64) throws -> RecordJournal.Entry? {
        // FileHandle reads are autoreleased; scanning a big journal would otherwise pile them up.
        try autoreleasepool {
            guard limit >= offset + 8 else { return nil }
            try handle.seek(toOffset: offset)
            guard let header = try handle.read(upToCount: 8), header.count == 8 else { return nil }
            var fields = ByteReader(header)
            let length: UInt32 = try fields.int()
            let crc: UInt32 = try fields.int()
            let end = offset + 8 + UInt64(length)
            guard length > 0, length <= 1 << 20, limit >= end,
                  let payload = try handle.read(upToCount: Int(length)), payload.count == Int(length),
                  CRC32.checksum(payload) == crc,
                  let entry = Self.decode(payload)
            else { return nil }
            offset = end
            return entry
        }
    }

    private static func decode(_ payload: Data) -> RecordJournal.Entry? {
        var body = ByteReader(payload)
        switch try? body.int() as UInt8 {
        case 1:
            return (try? RecordCodec.decode(body.rest())).map { .record($0) }
        case 2:
            guard let from: UInt32 = try? body.int(), let to: UInt32 = try? body.int(), from <= to else { return nil }
            return .gap(from...to)
        default:
            return nil
        }
    }
}

extension NSLock {
    /// `withLock` only exists from iOS 16, we support 15.
    func sync<T>(_ body: () throws -> T) rethrows -> T {
        lock()
        defer { unlock() }
        return try body()
    }
}
