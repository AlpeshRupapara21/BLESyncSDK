import BLESync
import BLESyncSimulator
import Foundation

let usage = "usage: blesync-demo [--seed N] [--records N] [--capacity N] [--faults] [--reboot]"

func quit(_ message: String) -> Never {
    FileHandle.standardError.write(Data((message + "\n").utf8))
    exit(2)
}

var arguments = CommandLine.arguments.dropFirst()
var seed: UInt64 = 1
var total = 200
var capacity: Int?
var faulty = false
var rebooting = false

func number<T: FixedWidthInteger>() -> T {
    guard let value = arguments.popFirst().flatMap({ T($0) }), value > 0 else { quit(usage) }
    return value
}

while let flag = arguments.popFirst() {
    switch flag {
    case "--seed": seed = number()
    case "--records": total = number()
    case "--capacity": capacity = number()
    case "--faults": faulty = true
    case "--reboot": rebooting = true
    default: quit(usage)
    }
}

let faults = faulty
    ? FaultPlan(dropRate: 0.1, duplicateRate: 0.1, reorderRate: 0.1, corruptRate: 0.05,
                garbageRate: 0.05, ackDropRate: 0.1, disconnectAfterPackets: 600)
    : .none
let directory = FileManager.default.temporaryDirectory.appendingPathComponent("blesync-demo-\(UUID().uuidString)")
var configuration = SyncConfiguration(storageDirectory: directory)
configuration.stallTimeout = 0.05
configuration.reconnect.initialDelay = 0.05
configuration.reconnect.maxAttempts = 10
configuration.logHandler = nil

let device = SimulatedDevice(seed: seed, bufferCapacity: capacity ?? total, faults: faults)
// With --reboot the second half is recorded after the device comes back up.
var later = rebooting ? total / 2 : 0
await device.generate(count: total - later)

let client = try BLESyncClient(configuration: configuration, simulating: device, seed: seed)
let started = Date()
guard let found = try await client.discover(timeout: 1).first else { quit("no device found") }
try await client.startSync(with: found.id)

let consumer = Task {
    var count = 0
    for await record in client.records() {
        print("record \(record.id)  type \(record.type.rawValue)  \(record.payload.count) bytes")
        count += 1
        if record.id == total { break }
    }
    return count
}

var lost: [ClosedRange<UInt32>] = []
events: for await event in client.events {
    switch event {
    case .connecting(let attempt): print("> connecting, attempt \(attempt)")
    case .connected: print("> connected")
    case .disconnected: print("> disconnected")
    case .deviceRebooted(let boot): print("> device rebooted, boot \(boot)")
    case .recordsLost(let range):
        lost.append(range)
        print("> lost records \(range.lowerBound)...\(range.upperBound)")
    case .caughtUp(let last):
        print("> caught up at \(last)")
        if later > 0 {
            print("> rebooting the device")
            await device.reboot()
            await device.generate(count: later)
            later = 0
        } else if last == total {
            break events
        }
    case .gaveUp: quit("gave up reconnecting")
    case .failed(let error): quit("sync failed: \(error)")
    }
}

let synced = await consumer.value
let stats = await client.stats
await client.stop()
try? FileManager.default.removeItem(at: directory)

let ranges = lost.map { "\($0.lowerBound)...\($0.upperBound)" }.joined(separator: ", ")
print("""

synced             \(synced)
lost               \(ranges.isEmpty ? "none" : ranges)
duplicates dropped \(stats.duplicatesDropped)
resends            \(stats.resendRequests)
elapsed            \(String(format: "%.2f s", Date().timeIntervalSince(started)))
""")
exit(0)
