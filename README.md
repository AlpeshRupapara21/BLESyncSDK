# BLESync

A small iOS SDK that pulls health records off a BLE wearable, stores them on the phone, and hands them to the app in order. It ships with an in-process simulated device, so everything except the CoreBluetooth adapter is tested without hardware.

- `BLESync`: the SDK.
- `BLESyncSimulator`: a fake wearable with seeded data and fault injection.
- `blesync-demo`: a command line demo.

## Requirements

- Swift 5.9 or later
- iOS 15 or macOS 12 or later
- No third-party dependencies

## Setup

```sh
swift build
swift test
swift run blesync-demo --records 300 --faults
```

Demo flags: `--seed N`, `--records N`, `--capacity N` (ring buffer size), `--faults`, `--reboot`. It prints record id, type and payload size, never contents.

iOS build:

```sh
xcodebuild -scheme BLESyncSDK-Package -destination 'generic/platform=iOS' build
```

To add it to an app, use File > Add Package Dependencies > Add Local in Xcode, or in another package:

```swift
dependencies: [.package(path: "../BLESyncSDK")],
targets: [
    .target(name: "App", dependencies: [.product(name: "BLESync", package: "BLESyncSDK")])
]
```

## Integrating in an app

Add to `Info.plist`, or iOS terminates the app on first Bluetooth use:

```xml
<key>NSBluetoothAlwaysUsageDescription</key>
<string>Used to sync data from your wearable.</string>
```

For sync while the app is in the background, also add the `bluetooth-central` background mode:

```xml
<key>UIBackgroundModes</key>
<array>
    <string>bluetooth-central</string>
</array>
```

The service and characteristic UUIDs in `SyncConfiguration` are placeholders. Set them to your firmware's.

## Public API

```swift
import BLESync

let directory = FileManager.default.urls(for: .applicationSupportDirectory, in: .userDomainMask)[0]
    .appendingPathComponent("wearable")
let client = try BLESyncClient(configuration: SyncConfiguration(storageDirectory: directory))

guard let device = try await client.discover(timeout: 5).first else { return }
try await client.startSync(with: device.id)   // returns at once, reconnects on its own

Task {
    for await event in client.events {
        if case .recordsLost(let range) = event { markMissing(range) }
    }
}

for await record in client.records(after: lastProcessedID) {
    try save(record)
    lastProcessedID = record.id
}
```

| Type | What it is |
| --- | --- |
| `BLESyncClient` | Actor. `discover`, `startSync`, `stop`, `records(after:)`, `events`, `lostRanges()`, `lastSyncedRecordID`, `isSyncing`. |
| `SyncedRecords` | `AsyncSequence` of stored records in id order. Stays open for new ones. |
| `SyncRecord` | `id`, `bootID`, `timestampMillis`, `type`, `payload`, `crc`. |
| `SyncEvent` | `connecting`, `connected`, `disconnected`, `deviceRebooted`, `recordsLost`, `caughtUp`, `gaveUp`, `failed`. |
| `SyncError` | `bluetoothUnavailable`, `deviceNotFound`, `connectionFailed`, `notConnected`, `alreadySyncing`, `deviceSequenceReset`, `storageFailure`. |
| `SyncConfiguration` | Storage directory, UUIDs, window, stall timeout, reconnect policy, log handler. |
| `DeviceID` | Opaque handle. `storedValue` and `init?(storedValue:)` let you reconnect on next launch. |
| `SyncLogHandler` | Plug in your own log sink. `OSLogHandler` is the default. |

Keep a reference to the client. Releasing it cancels the sync and ends `records()`.

## Architecture

```
            app
             |  startSync / records() / events
             v
      BLESyncClient ----------------> SyncedRecords
             |                              |  reads from disk
      ConnectionLoop (backoff)              |
             |                              |
        SyncEngine ----> Reassembler        |
             |   \-----> RecordJournal <----+
             |           (append, one fsync per batch)
             v
        BLETransport (package protocol)
          ^                    ^
          |                    |
  CoreBluetoothTransport   SimulatedTransport ---> SimulatedDevice
```

`BLETransport` and `BLEConnection` use `package` access: the simulator and tests can see them, apps cannot. No CoreBluetooth type appears in the public API.

## Wire protocol

All integers are little-endian.

Device to phone (notifications):

| Byte 0 | Name | Fields |
| --- | --- | --- |
| `0x10` | FRAGMENT | `recordID:u32` `index:u8` `count:u8` `chunk` |
| `0x11` | STATUS | `bootID:u32` `oldest:u32` `next:u32` |

Phone to device (writes with response):

| Byte 0 | Name | Fields |
| --- | --- | --- |
| `0x01` | START | `from:u32` `window:u8` |
| `0x02` | ACK | `through:u32`, cumulative |

Record, after reassembly:

| Field | Size | Notes |
| --- | --- | --- |
| `id` | u32 | Starts at 1, monotonic, survives reboots |
| `bootID` | u32 | Increments every reboot |
| `timestampMs` | u64 | Milliseconds since 1970 |
| `type` | u8 | |
| `len` | u16 | Payload length |
| `payload` | `len` | |
| `crc32` | u32 | Over all preceding bytes |

On START the device replies with STATUS, then streams from `max(from, oldest)` with at most `window` records un-ACKed. A record can use up to 255 fragments.

## Sync algorithm

- **Cursor.** The next id to store is `last journal id + 1`. It is read from the journal, so there is no separate cursor file to fall out of step.
- **Window.** The device keeps at most `window` (default 16) records in flight.
- **Reorder buffer.** Records ahead of the cursor, within the window, are held until the gap fills. They are kept across reconnects.
- **Cumulative ACK.** After storing a contiguous run, one `ACK(last)` is sent. A resent record below the cursor repeats the ACK, which covers a lost ACK.
- **Batching.** While the device has more to send, the phone holds up to half a window of records, then stores them together. A smaller batch is stored 50 ms after its first record, or sooner when it completes what the device reported or the link drops. The stall watchdog stores it too, as a backstop. Records produced while already caught up are stored one at a time. A slow link, or firmware with fewer than `window / 2` records in flight, gets smaller batches and more fsyncs.
- **Go-back-N.** To recover, the phone sends `START(cursor)` and the device rewinds. This happens on a CRC failure, when everything in the window except the next record has arrived, or on a stall.
- **Stall watchdog.** No progress for `stallTimeout` (3 s) triggers a resend. A resend that delivers no record doubles the wait before the next one, up to 4 timeouts, so a slow link is not rewound over and over. After `maxStallRetries` (4) the link is dropped, about 45 s when nothing arrives. While caught up it re-sends START every 5 timeouts, in case a live record was lost.
- **Backoff.** Reconnect delay doubles from 0.5 s to 30 s with 20% jitter. It resets only after a session that stored a record or a gap marker, so a link that connects and drops keeps backing off. This also applies when the device has nothing new. `maxAttempts` is unlimited by default; if you set it, such sessions count toward it.

STATUS carries no checksum and some reactions to it cannot be undone. A reboot, a lower counter or an overwritten range is acted on only after two reports agree. No fragment is stored or ACKed until the connection's STATUS has been accepted.

## Durability

`records.journal` is append-only. Each entry is `length:u32 crc32:u32 body`, where the body is a record or a gap marker.

- Records are written and fsync'd before they are ACKed.
- A batch is one write and one fsync, followed by one ACK.
- If the app dies mid-write, the next open keeps the whole entries and truncates the short or corrupt tail. Nothing in that batch was ACKed, so the device sends the missing records again. A read error fails the open instead of truncating.
- A failed write stops the sync with `.failed(.storageFailure)`. Nothing in it is ACKed. The next write cuts the file back to the committed end first.
- On iOS the file uses `completeUntilFirstUserAuthentication`, so background sync can write while the phone is locked.

## Loss detection

If STATUS says `oldest` is past the cursor, the ring buffer overwrote records. The SDK writes a gap marker, then emits `.recordsLost(range)`. The marker moves the cursor, so the same range is not reported again, even after a restart. `lostRanges()` returns every marker, for an app that was not listening when the event fired. Records that had already arrived and were waiting in the reorder buffer are stored, not counted as lost.

If the device's `next` or `bootID` goes backwards (factory reset), sync stops with `.failed(.deviceSequenceReset)` and local data is kept.

## Backpressure and memory

`records()` is pull-based. The iterator reads one entry from disk each time the consumer asks. A slow consumer falls behind on disk and costs no extra memory. The radio side does not wait for the consumer.

| Buffer | Bound |
| --- | --- |
| Incoming packets | 256 (CoreBluetooth), 512 (simulator). Overflow is dropped and re-requested. |
| Partial records | `window` records, each at most `maxPayloadSize` + 23 bytes |
| Reorder buffer | `window` records |
| Events | Newest 64 |

## Concurrency and lifecycle

- `BLESyncClient` and `SyncEngine` are actors.
- `RecordJournal` guards its state with a lock. Readers use their own file handles.
- All CoreBluetooth state lives on one serial queue. Every pending wait and write ends once, including on timeout, cancellation, disconnect and radio off.
- `startSync` twice throws `.alreadySyncing`. `stop()` returns after the session has wound down.
- The sync task holds no strong reference to the client.

## Logging and privacy

Logs carry states, counts, record ids, boot ids and a short hashed device tag. They never carry payloads, record timestamps or the device UUID. `SyncRecord.description` omits the payload, so an accidental `print` does not leak it.

## Requirements checklist

Test numbers are listed under the table.

| Requirement | Implementation | Test |
| --- | --- | --- |
| Swift Package, simple public API | `Package.swift`, `Public/` | 1, 14 |
| CoreBluetooth behind an internal protocol | `Transport/BLETransport.swift` | all integration tests run on it |
| Discovery and connection | `CoreBluetoothTransport`, `SimulatedTransport` | 15 (simulator only) |
| Reconnect with retry and backoff | `ConnectionLoop`, `Backoff` | 4, 15, 18, U6 |
| BLE data notifications | `BLEConnection.incoming` | 1 |
| Fragment reassembly | `Reassembler` | 1, 2, U4 |
| CRC validation | `CRC32`, `RecordCodec` | 2, U1, U2 |
| Acknowledgements | `SyncEngine.commit` | 2, 3 |
| Resume after disconnect | `SyncEngine.run`, journal cursor | 4, 8, 14 |
| Record id, boot id, timestamp, type, payload, CRC | `SyncRecord` | 1, U2 |
| Persist before ACK | `SyncEngine.commit`, `RecordJournal.append` | 3, 7 |
| No duplicate, missing or out-of-order records | `SyncEngine` cursor and reorder buffer | 1, 2, 4, 12 |
| Report records lost to buffer overwrite | `SyncEngine.commit`, gap marker, `lostRanges()` | 5, 6, U8 |
| Records as an `AsyncSequence` | `SyncedRecords` | 1, 9 |
| Backpressure, bounded memory | `SyncedRecords`, `Reassembler`, window | 9, U4, U5 |
| No CoreBluetooth types in public API | `Transport/CoreBluetoothTransport.swift` is internal | by construction |
| Swift concurrency, thread and lifecycle safety | actors, serial queue | 14, thread sanitizer |
| Structured logging without health data or ids | `Logging/` | 16 |
| Simulator: deterministic records from a seed | `SimulatedDevice.generate` | 13 |
| Simulator: fragments and sends | `SimulatedDevice` | 1 |
| Simulator: disconnect, drop, duplicate, reorder, CRC errors, delay, reboot | `FaultPlan`, `reboot` | 2, 4, 5, 12 |
| Simulator: circular buffer loss | `bufferCapacity` | 6 |
| Deterministic tests with seed, timing, randomness, I/O | injected seed and sleep, per-test directory, `crashNextWrite` | 7, 13 |
| Recovery after disconnect and reboot | `ConnectionLoop`, `SyncEngine` | 4, 5 |
| Crash during write | `RecordJournal` tail truncation | 7, U7 |
| Malformed data does not crash or hang | `ByteReader`, `Packet.decode`, watchdog | 10, U3, U5 |
| Slow link still makes progress | stall watchdog | 17 |
| Demo CLI | `Sources/blesync-demo` | run by hand |
| README | this file | |

Integration tests:

1. `testCleanLinkDeliversEveryRecordInOrder`
2. `testHostileLinkStillDeliversEveryRecordInOrder`
3. `testNeverACKsARecordThatIsNotOnDisk`
4. `testResumesAfterRepeatedDisconnects`
5. `testRebootWithPersistentBufferLosesNothing`, `testRebootThatClearsTheBufferReportsTheLossOnce`
6. `testOverwrittenRingBufferIsReportedAndTheRestSynced`
7. `testCrashDuringWriteIsRecoveredWithoutLossOrDuplicates`
8. `testRestartFetchesOnlyNewRecords`
9. `testMemoryStaysBoundedWithAnIdleThenSlowConsumer`
10. `testGarbageOnlyStreamEndsInGaveUp`
11. `testDeviceWithALowerRecordCounterStopsSync`, `testDeviceWithAnOlderBootIDStopsSync`
12. `testDelayedAndLossyLinkDeliversEveryRecordInOrder`
13. `testSameSeedGeneratesIdenticalRecords`, `testSameSeedAndFaultsGiveTheSameResult`
14. `testStopThenStartAgainResumesWithoutDuplicates`, `testStartingTwiceThrows`, `testReleasingTheClientMidSyncStopsEverything`
15. `testRetriesUntilTheDeviceAccepts`, `testGivesUpAfterMaxAttemptsAndCanBeRestarted`, `testDiscoverFindsTheDeviceOnlyWhileItIsReachable`
16. `testLogsContainNoHealthDataOrDeviceIdentifiers`
17. `testLinkSlowerThanTheStallTimeoutStillMakesProgress`
18. `testBackoffKeepsGrowingWhenTheLinkDropsRightAfterEveryStatus`

Unit tests: U1 CRC reference vector, U2 record round trip and rejection, U3 malformed input, U4 reassembler, U5 20,000-iteration fuzz, U6 backoff, U7 journal, U8 engine fed an exact packet sequence (held records survive an overwrite, a burst shares fsyncs, a part batch is still stored and does not wait for the stall timeout).

## Test results

From `swift test` on an Apple silicon Mac, Swift 6.3.3, Xcode 26.6 (package built in Swift 5 mode):

```
Executed 48 tests, with 0 failures (0 unexpected) in 19.857 (19.873) seconds
```

| Suite | Tests | Failures | Time |
| --- | --- | --- | --- |
| EngineTests | 7 | 0 | 1.356 s |
| FailureTests | 13 | 0 | 8.170 s |
| JournalTests | 8 | 0 | 0.047 s |
| ProtocolTests | 9 | 0 | 0.357 s |
| SyncTests | 11 | 0 | 9.927 s |

Also checked: five consecutive runs green, `swift test --sanitize=thread` with no reports, `swift build` with no warnings, and the iOS device build.

`swift run blesync-demo --records 300 --faults` ends with:

```
synced             300
lost               none
duplicates dropped 187
elapsed            3.00 s
```

The duplicate count and timing vary a little between runs, since resends depend on the clock.

## Size

| Target | Lines | Without blanks and comments |
| --- | --- | --- |
| `BLESync` | 1,479 | 1,131 |
| `BLESyncSimulator` | 326 | 265 |
| `blesync-demo` | 104 | 90 |
| Tests | 1,126 | 938 |

The `BLESync` release object files total 1,331,480 bytes on arm64 macOS, 155,260 of it machine code.

## Limitations and future work

- The CoreBluetooth transport compiles for iOS and macOS but has not been run against hardware.
- STATUS has no checksum. Requiring two matching reports makes a bad one very unlikely to matter, not impossible. A protocol revision should add a CRC.
- `fsync` protects against app crashes, not against sudden power loss. `F_FULLFSYNC` would, at a high cost per write.
- Damage in the middle of the journal truncates everything after it.
- The journal grows without limit. It needs compaction once the app confirms it has consumed records.
- Opening the journal scans the whole file.
- Use one client per storage directory and one directory per device. Nothing enforces it.
- `records()` skips lost ranges. Use the `recordsLost` event or `lostRanges()`. `events` has a single consumer and keeps only the newest 64.
- `lostRanges()` scans the journal on each call.
- Boot ids must only increase. A lower one is treated as a factory reset.
- The UUIDs in `SyncConfiguration` are not validated. CoreBluetooth traps on a malformed one.
- No CoreBluetooth state restoration, so iOS does not relaunch a terminated app to continue.
- On a lossy link each lost record at the head of the window costs at least one `stallTimeout`. Selective resend would be faster.
- A link that needs more than about 4 times `stallTimeout` between packets will not make progress.
- Record ids are 32-bit and wrap-around is not handled.
