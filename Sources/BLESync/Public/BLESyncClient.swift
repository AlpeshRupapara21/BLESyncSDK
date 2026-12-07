import Foundation

/// Entry point of the SDK.
///
/// ```swift
/// let client = try BLESyncClient(configuration: .init(storageDirectory: directory))
/// guard let device = try await client.discover().first else { return }
/// try await client.startSync(with: device.id)
///
/// for await record in client.records(after: lastProcessedID) {
///     handle(record)
/// }
/// ```
public actor BLESyncClient {
    /// Connection and sync lifecycle. Single consumer. Only the newest 64 events are kept
    /// while nobody is listening.
    public nonisolated let events: AsyncStream<SyncEvent>

    private nonisolated let eventSink: AsyncStream<SyncEvent>.Continuation
    private let config: SyncConfiguration
    private let transport: any BLETransport
    private let engine: SyncEngine
    private let log: Log
    private let sleep: @Sendable (TimeInterval) async throws -> Void
    private var rng: SeededGenerator
    private var syncTask: Task<Void, Never>?
    let journal: RecordJournal

    /// A client that talks to real hardware through CoreBluetooth.
    public init(configuration: SyncConfiguration) throws {
        #if canImport(CoreBluetooth)
        try self.init(configuration: configuration, transport: CoreBluetoothTransport(configuration: configuration))
        #else
        throw SyncError.bluetoothUnavailable
        #endif
    }

    /// Lets tests and the simulator swap the radio out and control time and randomness.
    package init(
        configuration: SyncConfiguration,
        transport: any BLETransport,
        seed: UInt64 = UInt64.random(in: .min ... .max),
        sleep: @escaping @Sendable (TimeInterval) async throws -> Void = {
            try await Task.sleep(nanoseconds: UInt64($0 * 1_000_000_000))
        }
    ) throws {
        let log = Log(handler: configuration.logHandler)
        let journal: RecordJournal
        do {
            journal = try RecordJournal(directory: configuration.storageDirectory)
        } catch {
            throw SyncError.storageFailure("cannot open journal")
        }
        if journal.recoveredTornBytes > 0 {
            log.warning("recovered from interrupted write", ["droppedBytes": "\(journal.recoveredTornBytes)"])
        }

        var continuation: AsyncStream<SyncEvent>.Continuation!
        let stream = AsyncStream(SyncEvent.self, bufferingPolicy: .bufferingNewest(64)) { continuation = $0 }
        let sink = continuation!
        self.events = stream
        self.eventSink = sink
        self.config = configuration
        self.transport = transport
        self.journal = journal
        self.log = log
        self.sleep = sleep
        self.rng = SeededGenerator(seed: seed)
        self.engine = SyncEngine(journal: journal, config: configuration, log: log) { sink.yield($0) }
    }

    deinit {
        syncTask?.cancel()
        journal.close()
        eventSink.finish()
    }

    /// Scans for wearables advertising the sync service.
    public func discover(timeout: TimeInterval = 5) async throws -> [DiscoveredDevice] {
        try await transport.discover(timeout: timeout)
    }

    /// Connects and keeps the device in sync in the background, reconnecting with backoff
    /// whenever the link drops. Returns immediately; watch `events`.
    public func startSync(with device: DeviceID) throws {
        guard syncTask == nil else { throw SyncError.alreadySyncing }
        log.info("sync starting", ["device": device.redacted])

        let sink = eventSink
        var loop = ConnectionLoop(
            device: device, transport: transport, engine: engine, policy: config.reconnect,
            log: log, sleep: sleep, emit: { sink.yield($0) }, rng: SeededGenerator(seed: rng.next())
        )
        syncTask = Task { [weak self] in
            let last = await loop.run()
            await self?.finish(last)
        }
    }

    /// Stops syncing and waits for the current session to wind down. Records already stored
    /// stay available through `records(after:)`.
    public func stop() async {
        guard let task = syncTask else { return }
        task.cancel()
        await task.value
    }

    /// Stored records with an id greater than `id`, in order, updating live as new ones
    /// arrive. Pass the last id you processed to resume after a restart.
    public nonisolated func records(after id: UInt32 = 0) -> SyncedRecords {
        SyncedRecords(journal: journal, afterID: id)
    }

    /// Every id range ever reported lost, oldest first. `events` can be missed; this is read
    /// from the journal and survives restarts.
    public nonisolated func lostRanges() -> [ClosedRange<UInt32>] {
        journal.gaps()
    }

    /// Highest record id accounted for on disk, stored or reported lost. 0 if none.
    public nonisolated var lastSyncedRecordID: UInt32 {
        journal.lastRecordID
    }

    public var isSyncing: Bool { syncTask != nil }

    package var stats: SyncStats {
        get async { await engine.stats }
    }

    private func finish(_ event: SyncEvent?) {
        syncTask = nil
        log.info("sync stopped")
        if let event { eventSink.yield(event) }
    }
}
