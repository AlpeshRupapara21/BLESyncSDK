import Foundation

package struct SyncStats: Sendable, Equatable {
    package var persisted = 0
    package var duplicatesDropped = 0
    package var malformedPackets = 0
    package var rejectedRecords = 0
    package var resendRequests = 0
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
    enum SessionEnd: Equatable {
        case linkLost(madeProgress: Bool)
        case fatal(SyncError)
    }

    /// Watchdog ticks between status refreshes while idle.
    private static let idleTicks = 5
    /// How long fragments that complete nothing can hold off a resend.
    private static let slowTicks = 10
    private static let maxPatience = 4

    private let journal: RecordJournal
    private let config: SyncConfiguration
    private let window: UInt32
    private let log: Log
    private let emit: @Sendable (SyncEvent) -> Void

    private var connection: (any BLEConnection)?
    private var reassembler: Reassembler
    private var reorder: [UInt32: SyncRecord] = [:]
    private var expected: UInt32 = 1
    private var knownNext: UInt32?
    private var lastBootID: UInt32?
    private var unconfirmed: DeviceStatus?
    private var reportedLast: UInt32?
    private var fatal: SyncError?

    private var progress = 0
    private var inbound = 0
    private var completed = 0
    private var resendMark = -1

    private(set) var stats = SyncStats()

    init(journal: RecordJournal, config: SyncConfiguration, log: Log, emit: @escaping @Sendable (SyncEvent) -> Void) {
        let window = min(max(config.window, 1), Int(UInt8.max))
        self.journal = journal
        self.config = config
        self.window = UInt32(window)
        self.log = log
        self.emit = emit
        self.reassembler = Reassembler(limits: .init(
            maxPartialRecords: max(2, window),
            maxRecordBytes: RecordCodec.headerSize + config.maxPayloadSize + 4
        ))
        self.lastBootID = journal.lastBootID
    }

    /// Held records stay valid across reconnects, but not across a new `startSync`, which
    /// may point at another device.
    func discardHeldRecords() {
        reorder.removeAll()
    }

    /// Syncs until the link drops, stalls for good, or something fatal happens.
    func run(_ conn: any BLEConnection) async -> SessionEnd {
        connection = conn
        reassembler.reset()
        knownNext = nil
        unconfirmed = nil
        reportedLast = nil
        resendMark = -1
        fatal = nil
        expected = journal.lastRecordID &+ 1
        let before = progress

        log.info("session started", ["resumeFrom": "\(expected)"])
        await sendStart()

        let watchdog = Task { await watch(conn) }
        defer { watchdog.cancel() }

        for await data in conn.incoming {
            await handle(data)
            if fatal != nil { break }
        }

        connection = nil
        if let fatal { return .fatal(fatal) }
        log.info("session ended")
        return .linkLost(madeProgress: progress != before || reportedLast != nil)
    }

    private func handle(_ data: Data) async {
        switch try? Packet.decode(data) {
        case .status(let status):
            await handle(status)
        case .fragment(let fragment):
            await handle(fragment)
        case nil:
            stats.malformedPackets += 1
            log.debug("dropped malformed packet", ["bytes": "\(data.count)"])
        }
    }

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
                await sendStart()
                return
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

        if oldest > expected {
            do {
                try skip(to: oldest)
            } catch {
                log.error("journal write failed")
                fatal = .storageFailure("journal write failed")
                return
            }
            reassembler.discard(below: expected)
            await send(.ack(through: expected - 1))
        }

        knownNext = status.next
        await commitReady()
        reportIfCaughtUp()
    }

    /// The device no longer has anything below `oldest`. Records already held here are
    /// still stored; only the ids that never arrived are lost.
    private func skip(to oldest: UInt32) throws {
        while expected < oldest {
            if let record = reorder.removeValue(forKey: expected) {
                try journal.append(record)
                expected += 1
                stats.persisted += 1
            } else {
                let held = reorder.keys.filter { $0 > expected && $0 < oldest }.min()
                let lost = expected...((held ?? oldest) - 1)
                try journal.appendGap(lost)
                log.warning("records overwritten on device", ["from": "\(lost.lowerBound)", "to": "\(lost.upperBound)"])
                emit(.recordsLost(lost))
                expected = lost.upperBound + 1
            }
            progress += 1
        }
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
        stats.peakPartialRecords = max(stats.peakPartialRecords, reassembler.peakPartialRecords)
        stats.peakBufferedFragmentBytes = max(stats.peakBufferedFragmentBytes, reassembler.peakBufferedBytes)

        guard let bytes else {
            if reassembler.bufferedBytes > buffered { inbound += 1 }
            return
        }
        guard let record = try? RecordCodec.decode(bytes, maxPayload: config.maxPayloadSize), record.id == id else {
            stats.rejectedRecords += 1
            log.warning("record failed validation", ["id": "\(id)"])
            await requestResend()
            return
        }

        reorder[id] = record
        completed += 1
        stats.peakReorderBuffer = max(stats.peakReorderBuffer, reorder.count)
        await commitReady()

        // Everything but `expected` has arrived, so the device is stuck on its window.
        if !reorder.isEmpty, reorder.count >= Int(window) - 1 {
            await requestResend()
        }
    }

    /// Persists everything contiguous from `expected`, then sends one cumulative ACK.
    private func commitReady() async {
        let first = expected
        while let record = reorder.removeValue(forKey: expected) {
            do {
                try journal.append(record)
            } catch {
                log.error("journal write failed")
                fatal = .storageFailure("journal write failed")
                return
            }
            expected &+= 1
            progress += 1
            stats.persisted += 1
        }

        guard expected != first else { return }
        reassembler.discard(below: expected)
        await send(.ack(through: expected - 1))
        reportIfCaughtUp()
    }

    private var isCaughtUp: Bool {
        guard let knownNext, unconfirmed == nil else { return false }
        return expected >= knownNext
    }

    private func reportIfCaughtUp() {
        guard isCaughtUp, reportedLast != expected - 1 else { return }
        reportedLast = expected - 1
        log.info("caught up", ["last": "\(expected - 1)"])
        emit(.caughtUp(lastRecordID: expected - 1))
    }

    private func watch(_ conn: any BLEConnection) async {
        let interval = UInt64(max(config.stallTimeout, 0.001) * 1_000_000_000)
        var seen = (progress: progress, inbound: inbound)
        var stalls = 0
        var quiet = 0
        var completedAtResend = completed
        var idle = 0
        var slow = 0

        while !Task.isCancelled {
            try? await Task.sleep(nanoseconds: interval)
            if Task.isCancelled { return }
            defer { seen = (progress, inbound) }

            if progress != seen.progress {
                stalls = 0
                quiet = 0
                slow = 0
            } else if inbound != seen.inbound, slow < Self.slowTicks {
                // A slow record is still arriving; rewinding now would restart it.
                slow += 1
                quiet = 0
            } else if isCaughtUp {
                // A live record can be lost without a trace, so look again now and then.
                stalls = 0
                idle += 1
                if idle == Self.idleTicks {
                    idle = 0
                    await sendStart()
                }
            } else if completed == completedAtResend, quiet + 1 < min(1 << min(stalls, 8), Self.maxPatience) {
                // Each resend rewinds the device. If the last one delivered nothing, the link
                // may be slower than `stallTimeout`, and a fixed rate would rewind it forever.
                quiet += 1
            } else if stalls >= config.maxStallRetries {
                log.warning("no progress, dropping link", ["retries": "\(stalls)"])
                await conn.close()
                return
            } else {
                quiet = 0
                completedAtResend = completed
                stalls += 1
                stats.resendRequests += 1
                log.info("stalled, re-requesting", ["from": "\(expected)", "try": "\(stalls)"])
                await sendStart()
            }
        }
    }

    /// At most one resend per unit of progress, so a burst of bad packets doesn't turn into
    /// a burst of START commands.
    private func requestResend() async {
        guard resendMark != progress else { return }
        resendMark = progress
        stats.resendRequests += 1
        await sendStart()
    }

    private func sendStart() async {
        await send(.start(from: expected, window: UInt8(window)))
    }

    private func send(_ command: Command) async {
        guard let connection else { return }
        do {
            try await connection.send(command.encode())
        } catch {
            // The link is going away; `incoming` finishes and the reconnect loop takes over.
            log.debug("write failed")
        }
    }
}
