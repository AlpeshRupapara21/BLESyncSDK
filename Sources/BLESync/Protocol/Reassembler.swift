import Foundation

/// Collects fragments until a record is complete. Partial records and their size are capped;
/// anything dropped is simply requested again.
struct Reassembler {
    struct Limits {
        var maxPartialRecords: Int
        var maxRecordBytes: Int
    }

    private struct Partial {
        var chunks: [Data?]
        var bytes = 0
    }

    private let limits: Limits
    private var partials: [UInt32: Partial] = [:]
    private(set) var bufferedBytes = 0
    private(set) var peakPartialRecords = 0
    private(set) var peakBufferedBytes = 0

    init(limits: Limits) {
        self.limits = limits
    }

    var partialCount: Int { partials.count }

    mutating func add(_ fragment: Fragment) -> Data? {
        let (id, index, count) = (fragment.recordID, Int(fragment.index), Int(fragment.count))
        let size = fragment.chunk.count
        guard index < count, size <= limits.maxRecordBytes else { return nil }
        if count == 1 {
            drop(id)
            return fragment.chunk
        }

        // A different fragment count means an earlier header was bad. Start over.
        if partials[id]?.chunks.count != count {
            drop(id)
            if partials.count >= limits.maxPartialRecords {
                // Evict the highest id; lower ids are needed sooner.
                guard let victim = partials.keys.max(), victim > id else { return nil }
                drop(victim)
            }
        }

        var partial = partials[id] ?? Partial(chunks: Array(repeating: nil, count: count))
        guard partial.chunks[index] == nil else { return nil }
        guard partial.bytes + size <= limits.maxRecordBytes else {
            drop(id)
            return nil
        }
        partial.chunks[index] = fragment.chunk

        if !partial.chunks.contains(nil) {
            drop(id)
            return partial.chunks.reduce(into: Data()) { $0.append($1!) }
        }
        partial.bytes += size
        bufferedBytes += size
        partials[id] = partial
        peakPartialRecords = max(peakPartialRecords, partials.count)
        peakBufferedBytes = max(peakBufferedBytes, bufferedBytes)
        return nil
    }

    mutating func discard(below id: UInt32) {
        partials.keys.filter { $0 < id }.forEach { drop($0) }
    }

    mutating func reset() {
        partials.removeAll()
        bufferedBytes = 0
    }

    private mutating func drop(_ id: UInt32) {
        bufferedBytes -= partials.removeValue(forKey: id)?.bytes ?? 0
    }
}
