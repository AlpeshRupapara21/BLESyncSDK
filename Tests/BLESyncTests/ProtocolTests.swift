import XCTest
@testable import BLESync

final class ProtocolTests: XCTestCase {
    private let sample = RecordCodec.encode(
        id: 7, bootID: 2, timestampMillis: 1_700_000_007_000, type: .spo2, payload: Data([1, 2, 3, 4, 5])
    )

    func testCRC32MatchesReferenceVector() {
        XCTAssertEqual(CRC32.checksum(Data("123456789".utf8)), 0xCBF4_3926)
    }

    func testRecordRoundTrip() throws {
        let record = try RecordCodec.decode(sample)
        XCTAssertEqual(record.id, 7)
        XCTAssertEqual(record.bootID, 2)
        XCTAssertEqual(record.timestampMillis, 1_700_000_007_000)
        XCTAssertEqual(record.type, .spo2)
        XCTAssertEqual(record.payload, Data([1, 2, 3, 4, 5]))
        XCTAssertEqual(RecordCodec.encode(record), sample)
    }

    func testRecordWithAnyFlippedByteIsRejected() {
        for index in sample.indices {
            var damaged = sample
            damaged[index] ^= 0x01
            XCTAssertThrowsError(try RecordCodec.decode(damaged), "byte \(index)")
        }
    }

    func testPacketsAndCommandsRoundTrip() throws {
        let packets: [Packet] = [
            .fragment(Fragment(recordID: 9, index: 1, count: 3, chunk: Data([0xAA, 0xBB]))),
            .status(DeviceStatus(bootID: 4, oldest: 10, next: 20)),
        ]
        for packet in packets {
            XCTAssertEqual(try Packet.decode(packet.encode()), packet)
        }
        for command in [Command.start(from: 100, window: 16), .ack(through: 99)] {
            XCTAssertEqual(try Command.decode(command.encode()), command)
        }
    }

    func testMalformedInputThrows() {
        let badPackets: [[UInt8]] = [
            [],
            [0x10],
            [0x10, 1, 0, 0, 0, 0],
            [0x10, 1, 0, 0, 0, 2, 2],
            [0x10, 1, 0, 0, 0, 0, 0],
            [0x10, 0xFF, 0xFF, 0xFF, 0xFF, 0, 1],
            [0x10, 0, 0, 0, 0, 0, 1],
            [0x11, 1, 0, 0, 0],
            [0x11, 1, 0, 0, 0, 5, 0, 0, 0, 4, 0, 0, 0],
            [0x11, 1, 0, 0, 0, 1, 0, 0, 0, 4, 0, 0, 0, 9],
            [0x42, 0, 0],
        ]
        for bytes in badPackets {
            XCTAssertThrowsError(try Packet.decode(Data(bytes)), "\(bytes)")
        }
        for bytes: [UInt8] in [[], [0x01, 1, 0], [0x02, 1, 0, 0, 0, 0], [0x09]] {
            XCTAssertThrowsError(try Command.decode(Data(bytes)), "\(bytes)")
        }
        XCTAssertThrowsError(try RecordCodec.decode(sample.dropLast()))
        XCTAssertThrowsError(try RecordCodec.decode(sample + [0]))
        XCTAssertThrowsError(try RecordCodec.decode(sample, maxPayload: 4))
    }

    func testReassemblerAcceptsAnyOrderAndIgnoresDuplicates() throws {
        var reassembler = Reassembler(limits: .init(maxPartialRecords: 4, maxRecordBytes: 100))
        let fragments = try XCTUnwrap(Packet.fragments(recordID: 7, bytes: sample, maxPacketSize: 15))
            .map(fragment)
        XCTAssertGreaterThan(fragments.count, 2)

        for piece in fragments.dropFirst().reversed() {
            XCTAssertNil(reassembler.add(piece))
            XCTAssertNil(reassembler.add(piece))
        }
        XCTAssertEqual(reassembler.add(fragments[0]), sample)
        XCTAssertEqual(reassembler.partialCount, 0)
        XCTAssertEqual(reassembler.bufferedBytes, 0)
    }

    func testReassemblerStartsOverWhenFragmentCountChanges() {
        var reassembler = Reassembler(limits: .init(maxPartialRecords: 4, maxRecordBytes: 100))
        XCTAssertNil(reassembler.add(piece(1, 0, of: 3, "stale")))
        XCTAssertNil(reassembler.add(piece(1, 0, of: 2, "he")))
        XCTAssertEqual(reassembler.add(piece(1, 1, of: 2, "llo")), Data("hello".utf8))
    }

    func testReassemblerEnforcesLimits() {
        var reassembler = Reassembler(limits: .init(maxPartialRecords: 2, maxRecordBytes: 8))
        XCTAssertNil(reassembler.add(piece(5, 0, of: 2, "aa")))
        XCTAssertNil(reassembler.add(piece(6, 0, of: 2, "bb")))

        XCTAssertNil(reassembler.add(piece(9, 0, of: 2, "late")))
        XCTAssertEqual(reassembler.partialCount, 2)
        XCTAssertNil(reassembler.add(piece(4, 0, of: 2, "early")))
        XCTAssertNil(reassembler.add(piece(6, 1, of: 2, "bb")), "6 was evicted to make room for 4")

        XCTAssertNil(reassembler.add(piece(5, 1, of: 2, "much too long")))
        XCTAssertNil(reassembler.add(piece(5, 1, of: 2, "1234567")))
        XCTAssertLessThanOrEqual(reassembler.bufferedBytes, 2 * 8)
    }

    func testFuzzedInputNeverTrapsAndStaysBounded() {
        var random = SeededGenerator(seed: 0xF022)
        var reassembler = Reassembler(limits: .init(maxPartialRecords: 8, maxRecordBytes: 128))

        for iteration in 0..<20_000 {
            var bytes: Data
            if iteration.isMultiple(of: 2) {
                bytes = Data((0..<Int.random(in: 0...40, using: &random)).map { _ in
                    UInt8.random(in: .min ... .max, using: &random)
                })
                if !bytes.isEmpty, Bool.random(using: &random) {
                    bytes[0] = Bool.random(using: &random) ? 0x10 : 0x11
                }
            } else {
                bytes = Bool.random(using: &random)
                    ? sample
                    : Packet.fragment(Fragment(recordID: .random(in: 0...20, using: &random), index: 0, count: 3,
                                               chunk: sample)).encode()
                for _ in 0..<Int.random(in: 1...4, using: &random) {
                    bytes[Int.random(in: bytes.indices, using: &random)] = .random(in: .min ... .max, using: &random)
                }
                bytes = bytes.prefix(Int.random(in: 0...bytes.count, using: &random))
            }

            _ = try? RecordCodec.decode(bytes, maxPayload: 64)
            _ = try? Command.decode(bytes)
            if case .fragment(let fragment) = try? Packet.decode(bytes) {
                _ = reassembler.add(fragment)
            }
        }
        XCTAssertLessThanOrEqual(reassembler.peakPartialRecords, 8)
        XCTAssertLessThanOrEqual(reassembler.peakBufferedBytes, 8 * 128)
    }

    private func fragment(_ packet: Data) throws -> Fragment {
        guard case .fragment(let fragment) = try Packet.decode(packet) else {
            throw WireError.invalidField("not a fragment")
        }
        return fragment
    }

    private func piece(_ id: UInt32, _ index: UInt8, of count: UInt8, _ text: String) -> Fragment {
        Fragment(recordID: id, index: index, count: count, chunk: Data(text.utf8))
    }
}
