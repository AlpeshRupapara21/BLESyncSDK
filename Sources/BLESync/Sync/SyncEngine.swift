import Foundation

package struct SyncStats: Sendable {
    package var duplicatesDropped = 0
    package var malformedPackets = 0
    package var rejectedRecords = 0
    package var peakReorderBuffer = 0
    package var peakPartialRecords = 0
    package var peakBufferedFragmentBytes = 0
}

/// Runs the sync protocol over one connection at a time.
///
/// Only `expected` is ever written next, so the journal stays ordered with no duplicates and no
/// holes apart from recorded gaps. A record is ACKed only after `journal.append` returned.
/// Anything that doesn't fit is dropped; the watchdog re-requests from `expected` and gives up
/// on the link if that doesn't help.
actor SyncEngine {
    /// Watchdog ticks between status refreshes while idle.
    private static let idleTicks = 5
    /// How long fragments that complete nothing can hold off a resend.
    private static let slowTicks = 10
    /// The longest a part batch waits for more records.
    private static let batchDelay: UInt64 = 50_000_000

    private let journal: RecordJournal
    private let config: SyncConfiguration
    private let window: UInt32
    private let log: Log
    private let emit: @Sendable (SyncEvent) -> Void

    private var connection: (any BLEConnection)?
    private var flush: Task<Void, Never>?
    private var reassembler: Reassembler
    private var reorder: [UInt32: SyncRecord] = [:]
    private var expected: UInt32 = 1
    private var knownNext: UInt32?
    private var lastBootID: UInt32?
    private var unconfirmed: DeviceStatus?
    private var reportedLast: UInt32?
    private var fatal: SyncError?
    private var inbound = 0
    private var completed = 0
    private var resentAt: UInt32 = 0
    private(set) var stats = SyncStats()

    init(journal: RecordJournal, config: SyncConfiguration, log: Log, emit: @escaping @Sendable (SyncEvent) -> Void) {
        let window = min(max(config.window, 1), Int(UInt8.max))
        let maxRecordBytes = RecordCodec.headerSize + config.maxPayloadSize + 4
        self.journal = journal
        self.config = config
        self.window = UInt32(window)
        self.log = log
        self.emit = emit
        reassembler = Reassembler(limits: .init(maxPartialRecords: max(2, window), maxRecordBytes: maxRecordBytes))
        lastBootID = journal.lastBootID
    }

    // MARK: - Session
    /// Held records stay valid across reconnects, but not across a new `startSync`, which
    /// may point at another device.
    func discardHeldRecords() {
        reorder.removeAll()
    }

    func run(_ conn: any BLEConnection) async -> (madeProgress: Bool, fatal: SyncError?) {
        connection = conn
        reassembler.discard(below: .max)
        (knownNext, unconfirmed, reportedLast, fatal, resentAt) = (nil, nil, nil, nil, 0)
        expected = journal.lastRecordID &+ 1
        let resumedAt = expected

        log.info("session started", ["resumeFrom": "\(expected)"])
        await sendStart()

        let watchdog = Task { await watch(conn) }
        defer {
            watchdog.cancel()
            cancelFlush()
        }

        for await data in conn.incoming {
            switch try? Packet.decode(data) {
            case .status(let status): await handle(status)
            case .fragment(let fragment): await handle(fragment)
            case nil:
                stats.malformedPackets += 1
                log.debug("dropped malformed packet", ["bytes": "\(data.count)"])
            }
            if fatal != nil { break }
        }
        // Not when cancelled: the client may be going away and closing the journal.
        if fatal == nil, !Task.isCancelled { await commit() }

        connection = nil
        if fatal == nil { log.info("session ended") }
        return (expected != resumedAt, fatal)
    }

    // MARK: - Packet handling
    private func handle(_ status: DeviceStatus) async {
        let rebooted = lastBootID.map { $0 != status.bootID } ?? false
        // Judged against a boot id that passed a CRC. `lastBootID` may come from a bad STATUS.
        let wentBack = status.next < expected || status.bootID < (journal.lastBootID ?? 0)
        let overwritten = status.oldest > expected
        var oldest = status.oldest

        // STATUS carries no checksum and acting on a bad one can't be undone, so anything
        // drastic has to be reported twice.
        if rebooted || wentBack || overwritten {
            guard let first = unconfirmed,
                  first.bootID == status.bootID,
                  (first.next < expected) == (status.next < expected),
                  (first.oldest > expected) == overwritten
            else {
                unconfirmed = status
                return await sendStart()
            }
            oldest = min(first.oldest, status.oldest)
        }
        unconfirmed = nil

        if wentBack {
            log.error("device sequence went backwards", ["deviceNext": "\(status.next)", "local": "\(expected - 1)"])
            fatal = .deviceSequenceReset
            return
        }
        if rebooted {
            log.info("device rebooted", ["boot": "\(status.bootID)"])
            emit(.deviceRebooted(bootID: status.bootID))
        }
        lastBootID = status.bootID
        knownNext = status.next
        await commit(lostBelow: oldest)
    }

    private func handle(_ fragment: Fragment) async {
        // Nothing is stored or ACKed until this connection's STATUS has been accepted, so a
        // reset device can't slip records in ahead of that check.
        guard unconfirmed == nil, let next = knownNext else { return }
        let id = fragment.recordID
        if id < expected {
            // Our ACK was probably lost. Repeat it once per resent record.
            if fragment.index == 0 {
                stats.duplicatesDropped += 1
                await send(.ack(through: expected - 1))
            }
            return
        }
        // Beyond the window is garbage or a device ignoring it. Either way it comes again.
        guard id - expected < window, reorder[id] == nil else { return }
        knownNext = max(next, id + 1)

        let buffered = reassembler.bufferedBytes
        let bytes = reassembler.add(fragment)
        stats.peakPartialRecords = reassembler.peakPartialRecords
        stats.peakBufferedFragmentBytes = reassembler.peakBufferedBytes

        guard let bytes else {
            if reassembler.bufferedBytes > buffered { inbound += 1 }
            return
        }
        guard let record = try? RecordCodec.decode(bytes, maxPayload: config.maxPayloadSize), record.id == id else {
            stats.rejectedRecords += 1
            log.warning("record failed validation", ["id": "\(id)"])
            return await requestResend()
        }

        reorder[id] = record
        completed += 1
        stats.peakReorderBuffer = max(stats.peakReorderBuffer, reorder.count)
        // While the device has more to send, let a few records share one fsync. Half the
        // window leaves it free to keep sending meanwhile.
        let held = UInt32(reorder.count)
        if held < window / 2, expected + held < next { return scheduleFlush() }
        await commit()

        // Everything but `expected` has arrived, so the device is stuck on its window.
        if !reorder.isEmpty, reorder.count >= Int(window) - 1 {
            await requestResend()
        }
    }

    // MARK: - Commit
    /// Persists everything contiguous from `expected` in one write, then sends one cumulative
    /// ACK. The device no longer has anything below `oldest`, so ids there that never arrived
    /// are lost.
    private func commit(lostBelow oldest: UInt32 = 0) async {
        cancelFlush()
        var batch: [RecordJournal.Entry] = []
        var end = expected
        while true {
            if let record = reorder.removeValue(forKey: end) {
                batch.append(.record(record))
                end &+= 1
            } else if end < oldest {
                let lost = end...(min(reorder.keys.min() ?? oldest, oldest) - 1)
                batch.append(.gap(lost))
                end = lost.upperBound + 1
            } else {
                break
            }
        }

        if !batch.isEmpty {
            do {
                try journal.append(batch)
            } catch {
                log.error("journal write failed")
                fatal = .storageFailure("journal write failed")
                return
            }
            expected = end
            for case .gap(let lost) in batch {
                log.warning("records overwritten on device",
                            ["from": "\(lost.lowerBound)", "to": "\(lost.upperBound)"])
                emit(.recordsLost(lost))
            }
            reassembler.discard(below: expected)
            await send(.ack(through: expected - 1))
        }
        if isCaughtUp, reportedLast != expected - 1 {
            reportedLast = expected - 1
            log.info("caught up", ["last": "\(expected - 1)"])
            emit(.caughtUp(lastRecordID: expected - 1))
        }
    }

    /// One timer per batch, started by its first record, so later arrivals can't push the
    /// write back.
    private func scheduleFlush() {
        guard flush == nil else { return }
        flush = Task {
            try? await Task.sleep(nanoseconds: Self.batchDelay)
            if Task.isCancelled { return }
            await commit()
            // The read loop may be idle, so closing the link is how it learns of a failure.
            if fatal != nil { await connection?.close() }
        }
    }

    private func cancelFlush() {
        flush?.cancel()
        flush = nil
    }

    private var isCaughtUp: Bool {
        unconfirmed == nil && knownNext.map { expected >= $0 } == true
    }

    // MARK: - Watchdog
    private func watch(_ conn: any BLEConnection) async {
        let interval = UInt64(max(config.stallTimeout, 0.001) * 1_000_000_000)
        var seen = (expected: expected, inbound: inbound)
        var (stalls, quiet, slow, idle) = (0, 0, 0, 0)
        var completedAtResend = completed

        while !Task.isCancelled {
            try? await Task.sleep(nanoseconds: interval)
            if Task.isCancelled { return }
            // A batch that stopped growing is stored now, so it can't pass for a stall.
            await commit()
            if fatal != nil { return await conn.close() }
            defer { seen = (expected, inbound) }

            if expected != seen.expected {
                (stalls, quiet, slow) = (0, 0, 0)
            } else if inbound != seen.inbound, slow < Self.slowTicks {
                // A slow record is still arriving; rewinding now would restart it.
                slow += 1
                quiet = 0
            } else if isCaughtUp {
                // A live record can be lost without a trace, so look again now and then.
                stalls = 0
                idle = (idle + 1) % Self.idleTicks
                if idle == 0 { await sendStart() }
            } else if completed == completedAtResend, quiet + 1 < 1 << min(stalls, 2) {
                // Each resend rewinds the device. If the last one delivered nothing, the link
                // may be slower than `stallTimeout`, and a fixed rate would rewind it forever.
                quiet += 1
            } else if stalls >= config.maxStallRetries {
                log.warning("no progress, dropping link", ["retries": "\(stalls)"])
                return await conn.close()
            } else {
                quiet = 0
                completedAtResend = completed
                stalls += 1
                log.info("stalled, re-requesting", ["from": "\(expected)", "try": "\(stalls)"])
                await sendStart()
            }
        }
    }

    // MARK: - Sending
    /// At most one resend per unit of progress, so a burst of bad packets doesn't turn into
    /// a burst of START commands.
    private func requestResend() async {
        guard resentAt != expected else { return }
        resentAt = expected
        await sendStart()
    }

    private func sendStart() async {
        await send(.start(from: expected, window: UInt8(window)))
    }

    private func send(_ command: Command) async {
        do {
            try await connection?.send(command.encode())
        } catch {
            // The link is going away; `incoming` finishes and the reconnect loop takes over.
            log.debug("write failed")
        }
    }
}
