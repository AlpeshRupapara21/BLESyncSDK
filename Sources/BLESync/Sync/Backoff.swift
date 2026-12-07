import Foundation

enum Backoff {
    /// Exponential backoff with jitter. `unitRandom` is in 0..<1 and comes from a
    /// seeded generator so tests are reproducible.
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
