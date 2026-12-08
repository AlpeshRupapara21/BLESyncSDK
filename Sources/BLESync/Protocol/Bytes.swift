import Foundation

struct WireError: Error {}

/// Little-endian reader that never traps on short input.
struct ByteReader {
    private var data: Data

    init(_ data: Data) {
        self.data = data
    }

    var remaining: Int { data.count }

    mutating func int<T: FixedWidthInteger>() throws -> T {
        try bytes(MemoryLayout<T>.size).reversed().reduce(0) { $0 << 8 | T($1) }
    }

    mutating func bytes(_ count: Int) throws -> Data {
        guard count >= 0, data.count >= count else { throw WireError() }
        defer { data = data.dropFirst(count) }
        return Data(data.prefix(count))
    }

    mutating func rest() -> Data {
        defer { data = Data() }
        return Data(data)
    }
}

extension Data {
    /// A tag byte followed by little-endian words, the shape of most messages here.
    init(tag: UInt8, _ words: UInt32...) {
        self.init([tag])
        words.forEach { appendLE($0) }
    }

    mutating func appendLE<T: FixedWidthInteger>(_ value: T) {
        Swift.withUnsafeBytes(of: value.littleEndian) { append(contentsOf: $0) }
    }
}

/// CRC-32/ISO-HDLC (the zlib one).
enum CRC32 {
    private static let table: [UInt32] = (0..<256).map { i in
        (0..<8).reduce(UInt32(i)) { c, _ in c & 1 != 0 ? 0xEDB8_8320 ^ (c >> 1) : c >> 1 }
    }

    static func checksum(_ data: Data) -> UInt32 {
        ~data.reduce(0xFFFF_FFFF) { crc, byte in table[Int((crc ^ UInt32(byte)) & 0xFF)] ^ (crc >> 8) }
    }
}
