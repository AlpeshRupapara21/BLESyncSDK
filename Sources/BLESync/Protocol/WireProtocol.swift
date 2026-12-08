import Foundation

package struct Fragment: Equatable {
    var recordID: UInt32
    var index: UInt8
    var count: UInt8
    var chunk: Data
}

package struct DeviceStatus: Equatable, Sendable {
    var bootID: UInt32
    /// Oldest record still in the device's ring buffer.
    var oldest: UInt32
    /// The id the next generated record will get. `oldest == next` means empty.
    var next: UInt32

    package init(bootID: UInt32, oldest: UInt32, next: UInt32) {
        self.bootID = bootID
        self.oldest = oldest
        self.next = next
    }
}

package enum Packet: Equatable {
    case fragment(Fragment)
    case status(DeviceStatus)

    static func decode(_ data: Data) throws -> Packet {
        var r = ByteReader(data)
        switch try r.int() as UInt8 {
        case 0x10:
            let id: UInt32 = try r.int()
            let index: UInt8 = try r.int()
            let count: UInt8 = try r.int()
            guard index < count else { throw WireError.invalidField("fragment index") }
            // Ids start at 1, and the cursor is `id + 1`, so neither end is usable.
            guard id > 0, id < UInt32.max else { throw WireError.invalidField("record id") }
            return .fragment(Fragment(recordID: id, index: index, count: count, chunk: r.rest()))
        case 0x11:
            let status = DeviceStatus(bootID: try r.int(), oldest: try r.int(), next: try r.int())
            guard status.oldest <= status.next, r.remaining == 0 else { throw WireError.invalidField("status") }
            return .status(status)
        default:
            throw WireError.invalidField("type")
        }
    }

    package func encode() -> Data {
        switch self {
        case .fragment(let f):
            var data = Data([0x10])
            data.appendLE(f.recordID)
            return data + [f.index, f.count] + f.chunk
        case .status(let s):
            var data = Data([0x11])
            [s.bootID, s.oldest, s.next].forEach { data.appendLE($0) }
            return data
        }
    }

    /// nil if the record would need more than 255 fragments.
    package static func fragments(recordID: UInt32, bytes: Data, maxPacketSize: Int) -> [Data]? {
        let chunkSize = max(1, maxPacketSize - 7)  // type, id, index, count
        let total = max(1, (bytes.count + chunkSize - 1) / chunkSize)
        guard total <= 255 else { return nil }
        return (0..<total).map { i in
            let chunk = Data(bytes.dropFirst(i * chunkSize).prefix(chunkSize))
            return Packet.fragment(Fragment(recordID: recordID, index: UInt8(i), count: UInt8(total), chunk: chunk))
                .encode()
        }
    }
}

package enum Command: Equatable {
    case start(from: UInt32, window: UInt8)
    case ack(through: UInt32)

    func encode() -> Data {
        switch self {
        case let .start(from, window):
            var data = Data([0x01])
            data.appendLE(from)
            return data + [window]
        case let .ack(through):
            var data = Data([0x02])
            data.appendLE(through)
            return data
        }
    }

    package static func decode(_ data: Data) throws -> Command {
        var r = ByteReader(data)
        let command: Command
        switch try r.int() as UInt8 {
        case 0x01: command = .start(from: try r.int(), window: try r.int())
        case 0x02: command = .ack(through: try r.int())
        default: throw WireError.invalidField("type")
        }
        guard r.remaining == 0 else { throw WireError.invalidField("trailing bytes") }
        return command
    }
}

package enum RecordCodec {
    static let headerSize = 19

    package static func encode(
        id: UInt32, bootID: UInt32, timestampMillis: UInt64, type: RecordType, payload: Data
    ) -> Data {
        var data = Data(capacity: headerSize + payload.count + 4)
        data.appendLE(id)
        data.appendLE(bootID)
        data.appendLE(timestampMillis)
        data.append(type.rawValue)
        data.appendLE(UInt16(clamping: payload.count))
        data.append(payload.prefix(Int(UInt16.max)))
        data.appendLE(CRC32.checksum(data))
        return data
    }

    static func encode(_ record: SyncRecord) -> Data {
        encode(id: record.id, bootID: record.bootID, timestampMillis: record.timestampMillis,
               type: record.type, payload: record.payload)
    }

    static func decode(_ data: Data, maxPayload: Int = Int(UInt16.max)) throws -> SyncRecord {
        var r = ByteReader(data)
        let id: UInt32 = try r.int()
        let bootID: UInt32 = try r.int()
        let timestamp: UInt64 = try r.int()
        let type = RecordType(rawValue: try r.int())
        let length = Int(try r.int() as UInt16)
        guard length <= maxPayload else { throw WireError.invalidField("payload length") }
        let payload = try r.bytes(length)
        let crc: UInt32 = try r.int()
        guard r.remaining == 0 else { throw WireError.invalidField("trailing bytes") }
        guard CRC32.checksum(data.prefix(headerSize + length)) == crc else { throw WireError.invalidField("crc") }
        return SyncRecord(id: id, bootID: bootID, timestampMillis: timestamp, type: type, payload: payload, crc: crc)
    }
}
