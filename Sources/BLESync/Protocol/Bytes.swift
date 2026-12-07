import Foundation

package enum WireError: Error, Equatable {
    case truncated
    case unknownType(UInt8)
    case invalidField(String)
    case crcMismatch
}

/// Little-endian reader that never traps on short input.
package struct ByteReader {
    private let data: Data
    private var offset: Int

    package init(_ data: Data) {
        self.data = data
        self.offset = data.startIndex
    }

    package var remaining: Int { data.endIndex - offset }

    package mutating func u8() throws -> UInt8 {
        guard remaining >= 1 else { throw WireError.truncated }
        defer { offset += 1 }
        return data[offset]
    }

    package mutating func u16() throws -> UInt16 { try int(UInt16.self) }
    package mutating func u32() throws -> UInt32 { try int(UInt32.self) }
    package mutating func u64() throws -> UInt64 { try int(UInt64.self) }

    package mutating func bytes(_ count: Int) throws -> Data {
        guard count >= 0, remaining >= count else { throw WireError.truncated }
        defer { offset += count }
        return Data(data[offset..<offset + count])
    }

    package mutating func rest() -> Data {
        defer { offset = data.endIndex }
        return Data(data[offset...])
    }

    private mutating func int<T: FixedWidthInteger>(_: T.Type) throws -> T {
        let size = MemoryLayout<T>.size
        guard remaining >= size else { throw WireError.truncated }
        var value: T = 0
        for i in 0..<size {
            value |= T(data[offset + i]) << (8 * i)
        }
        offset += size
        return value
    }
}

extension Data {
    package mutating func appendLE<T: FixedWidthInteger>(_ value: T) {
        var le = value.littleEndian
        Swift.withUnsafeBytes(of: &le) { append(contentsOf: $0) }
    }
}
