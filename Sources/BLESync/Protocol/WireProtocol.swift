import Foundation

// Wire format (all integers little-endian)
//
// Device -> phone (notifications on the data characteristic)
//   0x10 FRAGMENT  recordID:u32 index:u8 count:u8 chunk:...
//   0x11 STATUS    bootID:u32 oldest:u32 next:u32
//
// Phone -> device (writes on the control characteristic)
//   0x01 START     from:u32 window:u8
//   0x02 ACK       through:u32        (cumulative)
//
// A record, once reassembled from its fragments:
//   id:u32 bootID:u32 timestampMs:u64 type:u8 length:u16 payload[length] crc32:u32
//   crc32 covers everything before it.

package struct Fragment: Equatable, Sendable {
    package var recordID: UInt32
    package var index: UInt8
    package var count: UInt8
    package var chunk: Data

    package init(recordID: UInt32, index: UInt8, count: UInt8, chunk: Data) {
        self.recordID = recordID
        self.index = index
        self.count = count
        self.chunk = chunk
    }
}

package struct DeviceStatus: Equatable, Sendable {
    package var bootID: UInt32
    /// Oldest record still in the device's ring buffer.
    package var oldest: UInt32
    /// The id the next generated record will get. `oldest == next` means empty.
    package var next: UInt32

    package init(bootID: UInt32, oldest: UInt32, next: UInt32) {
        self.bootID = bootID
        self.oldest = oldest
        self.next = next
    }
}

package enum Packet: Equatable, Sendable {
    case fragment(Fragment)
    case status(DeviceStatus)

    static let fragmentHeaderSize = 7

    package static func decode(_ data: Data) throws -> Packet {
        var r = ByteReader(data)
        let type = try r.u8()
        switch type {
        case 0x10:
            let id = try r.u32()
            let index = try r.u8()
            let count = try r.u8()
            guard count > 0, index < count else { throw WireError.invalidField("fragment index") }
            // Ids start at 1, and the cursor is `id + 1`, so neither end is usable.
            guard id > 0, id < UInt32.max else { throw WireError.invalidField("record id") }
            return .fragment(Fragment(recordID: id, index: index, count: count, chunk: r.rest()))
        case 0x11:
            let s = DeviceStatus(bootID: try r.u32(), oldest: try r.u32(), next: try r.u32())
            guard s.oldest <= s.next, r.remaining == 0 else { throw WireError.invalidField("status") }
            return .status(s)
        default:
            throw WireError.unknownType(type)
        }
    }

    package func encode() -> Data {
        var d = Data()
        switch self {
        case .fragment(let f):
            d.append(0x10)
            d.appendLE(f.recordID)
            d.append(f.index)
            d.append(f.count)
            d.append(f.chunk)
        case .status(let s):
            d.append(0x11)
            d.appendLE(s.bootID)
            d.appendLE(s.oldest)
            d.appendLE(s.next)
        }
        return d
    }

    /// Split an encoded record into notification-sized packets.
    /// Returns nil if it would need more than 255 fragments.
    package static func fragments(recordID: UInt32, bytes: Data, maxPacketSize: Int) -> [Data]? {
        let chunkSize = max(1, maxPacketSize - fragmentHeaderSize)
        let total = max(1, (bytes.count + chunkSize - 1) / chunkSize)
        guard total <= 255 else { return nil }

        return (0..<total).map { i in
            let start = bytes.startIndex + i * chunkSize
            let end = min(start + chunkSize, bytes.endIndex)
            let f = Fragment(recordID: recordID, index: UInt8(i), count: UInt8(total), chunk: Data(bytes[start..<end]))
            return Packet.fragment(f).encode()
        }
    }
}

package enum Command: Equatable, Sendable {
    case start(from: UInt32, window: UInt8)
    case ack(through: UInt32)

    package func encode() -> Data {
        var d = Data()
        switch self {
        case let .start(from, window):
            d.append(0x01)
            d.appendLE(from)
            d.append(window)
        case let .ack(through):
            d.append(0x02)
            d.appendLE(through)
        }
        return d
    }

    package static func decode(_ data: Data) throws -> Command {
        var r = ByteReader(data)
        let command: Command
        switch try r.u8() {
        case 0x01: command = .start(from: try r.u32(), window: try r.u8())
        case 0x02: command = .ack(through: try r.u32())
        case let type: throw WireError.unknownType(type)
        }
        guard r.remaining == 0 else { throw WireError.invalidField("trailing bytes") }
        return command
    }
}

package enum RecordCodec {
    static let headerSize = 19 // 4 + 4 + 8 + 1 + 2

    package static func encode(id: UInt32, bootID: UInt32, timestampMillis: UInt64, type: RecordType, payload: Data) -> Data {
        var d = Data(capacity: headerSize + payload.count + 4)
        d.appendLE(id)
        d.appendLE(bootID)
        d.appendLE(timestampMillis)
        d.append(type.rawValue)
        d.appendLE(UInt16(clamping: payload.count))
        d.append(payload.prefix(Int(UInt16.max)))
        d.appendLE(CRC32.checksum(d))
        return d
    }

    package static func encode(_ record: SyncRecord) -> Data {
        encode(id: record.id, bootID: record.bootID, timestampMillis: record.timestampMillis,
               type: record.type, payload: record.payload)
    }

    package static func decode(_ data: Data, maxPayload: Int = Int(UInt16.max)) throws -> SyncRecord {
        var r = ByteReader(data)
        let id = try r.u32()
        let boot = try r.u32()
        let ts = try r.u64()
        let type = RecordType(rawValue: try r.u8())
        let length = Int(try r.u16())
        guard length <= maxPayload else { throw WireError.invalidField("payload length") }
        let payload = try r.bytes(length)
        let crc = try r.u32()
        guard r.remaining == 0 else { throw WireError.invalidField("trailing bytes") }

        let covered = data.prefix(headerSize + length)
        guard CRC32.checksum(covered) == crc else { throw WireError.crcMismatch }

        return SyncRecord(id: id, bootID: boot, timestampMillis: ts, type: type, payload: payload, crc: crc)
    }
}
