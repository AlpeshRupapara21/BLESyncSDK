import Foundation

/// Collects fragments until a record is complete.
///
/// Everything here is bounded: number of half-built records, fragments per record
/// and bytes per record. When we're over a limit we throw away the record that's
/// furthest from what we need next. The sync engine will re-request it later, so
/// dropping is always safe; buffering forever is not.
struct Reassembler {
    struct Limits {
        var maxPartialRecords: Int
        var maxRecordBytes: Int
    }

    private struct Partial {
        var chunks: [Data?]
        var received = 0
        var bytes = 0
    }

    private let limits: Limits
    private var partials: [UInt32: Partial] = [:]

    /// Diagnostics, used by the tests to prove memory stays bounded.
    private(set) var bufferedBytes = 0
    private(set) var peakPartialRecords = 0
    private(set) var peakBufferedBytes = 0

    init(limits: Limits) {
        self.limits = limits
    }

    var partialCount: Int { partials.count }

    /// Returns the full record bytes once the last missing fragment arrives.
    mutating func add(_ f: Fragment) -> Data? {
        guard f.count > 0, f.index < f.count else { return nil }
        guard f.chunk.count <= limits.maxRecordBytes else { return nil }

        if f.count == 1 {
            drop(f.recordID)
            return f.chunk
        }

        if var existing = partials[f.recordID], existing.chunks.count == Int(f.count) {
            let i = Int(f.index)
            guard existing.chunks[i] == nil else { return nil } // duplicate fragment
            guard existing.bytes + f.chunk.count <= limits.maxRecordBytes else {
                drop(f.recordID)
                return nil
            }
            existing.chunks[i] = f.chunk
            existing.received += 1
            existing.bytes += f.chunk.count
            bufferedBytes += f.chunk.count

            if existing.received == existing.chunks.count {
                drop(f.recordID, current: existing)
                return existing.chunks.reduce(into: Data()) { $0.append($1!) }
            }
            partials[f.recordID] = existing
            notePeaks()
            return nil
        }

        // Either a brand new record or the device changed its mind about the
        // fragment count (e.g. a corrupted header earlier). Start over.
        drop(f.recordID)
        guard makeRoom(for: f.recordID) else { return nil }

        var p = Partial(chunks: Array(repeating: nil, count: Int(f.count)))
        p.chunks[Int(f.index)] = f.chunk
        p.received = 1
        p.bytes = f.chunk.count
        partials[f.recordID] = p
        bufferedBytes += p.bytes
        notePeaks()
        return nil
    }

    mutating func discard(below id: UInt32) {
        for key in partials.keys where key < id {
            drop(key)
        }
    }

    mutating func reset() {
        partials.removeAll()
        bufferedBytes = 0
    }

    private mutating func makeRoom(for id: UInt32) -> Bool {
        guard partials.count >= limits.maxPartialRecords else { return true }
        // Evict the highest id; lower ids are needed sooner.
        guard let victim = partials.keys.max(), victim > id else { return false }
        drop(victim)
        return true
    }

    private mutating func drop(_ id: UInt32, current: Partial? = nil) {
        if let p = current ?? partials[id] {
            bufferedBytes -= p.bytes
        }
        partials[id] = nil
    }

    private mutating func notePeaks() {
        peakPartialRecords = max(peakPartialRecords, partials.count)
        peakBufferedBytes = max(peakBufferedBytes, bufferedBytes)
    }
}
