import Foundation

/// Connect, sync, back off, repeat. It holds no reference to the client, so releasing the
/// client cancels the sync instead of leaking it.
struct ConnectionLoop: Sendable {
    let device: DeviceID
    let transport: any BLETransport
    let engine: SyncEngine
    let policy: ReconnectPolicy
    let log: Log
    let sleep: @Sendable (TimeInterval) async throws -> Void
    let emit: @Sendable (SyncEvent) -> Void
    var rng: SeededGenerator

    /// Returns the event that ended the loop, or nil if it was cancelled.
    mutating func run() async -> SyncEvent? {
        var attempt = 0
        await engine.discardHeldRecords()

        while !Task.isCancelled {
            attempt += 1
            emit(.connecting(attempt: attempt))

            do {
                let conn = try await transport.connect(to: device)
                emit(.connected)
                log.info("connected", ["device": device.redacted, "attempt": "\(attempt)"])

                let end = await engine.run(conn)
                await conn.close()
                emit(.disconnected)

                switch end {
                case .fatal(let error):
                    log.error("sync stopped on fatal error", ["error": "\(error)"])
                    return .failed(error)
                case .linkLost(let progressed):
                    // A session that achieved nothing keeps growing the backoff, so a
                    // flapping link doesn't turn into a tight loop.
                    if progressed { attempt = 0 }
                }
            } catch {
                log.warning("connect failed", ["attempt": "\(attempt)"])
            }

            if Task.isCancelled { break }
            if let maxAttempts = policy.maxAttempts, attempt >= maxAttempts {
                log.warning("giving up", ["attempts": "\(attempt)"])
                return .gaveUp
            }

            let delay = Backoff.delay(attempt: max(attempt, 1), policy: policy,
                                      unitRandom: Double.random(in: 0..<1, using: &rng))
            log.debug("reconnecting", ["inSeconds": String(format: "%.2f", delay)])
            do { try await sleep(delay) } catch { break }
        }
        return nil
    }
}

enum Backoff {
    /// `unitRandom` is in 0..<1 and comes from a seeded generator, so tests are reproducible.
    static func delay(attempt: Int, policy: ReconnectPolicy, unitRandom: Double) -> TimeInterval {
        let exponent = Double(min(max(attempt - 1, 0), 30))
        let raw = min(policy.maxDelay, policy.initialDelay * pow(2, exponent))
        let jitter = min(max(policy.jitter, 0), 1)
        return raw * (1 - jitter * unitRandom)
    }
}

/// SplitMix64. Tiny, fast and deterministic for a given seed.
package struct SeededGenerator: RandomNumberGenerator, Sendable {
    private var state: UInt64

    package init(seed: UInt64) {
        state = seed
    }

    package mutating func next() -> UInt64 {
        state &+= 0x9E37_79B9_7F4A_7C15
        var z = state
        z = (z ^ (z >> 30)) &* 0xBF58_476D_1CE4_E5B9
        z = (z ^ (z >> 27)) &* 0x94D0_49BB_1331_11EB
        return z ^ (z >> 31)
    }
}
