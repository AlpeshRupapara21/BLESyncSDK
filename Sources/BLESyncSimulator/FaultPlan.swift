import Foundation

/// What can go wrong on the simulated link. Rates are probabilities in 0...1, drawn from
/// the device's seed.
public struct FaultPlan: Sendable {
    public var dropRate: Double
    public var duplicateRate: Double
    /// The packet is held back and delivered after the next one.
    public var reorderRate: Double
    /// One byte of the packet is flipped.
    public var corruptRate: Double
    /// Random bytes are injected ahead of the packet.
    public var garbageRate: Double
    public var ackDropRate: Double
    /// Every connection is cut after this many notifications.
    public var disconnectAfterPackets: Int?
    public var packetDelay: TimeInterval

    public init(
        dropRate: Double = 0, duplicateRate: Double = 0, reorderRate: Double = 0,
        corruptRate: Double = 0, garbageRate: Double = 0, ackDropRate: Double = 0,
        disconnectAfterPackets: Int? = nil, packetDelay: TimeInterval = 0
    ) {
        self.dropRate = dropRate
        self.duplicateRate = duplicateRate
        self.reorderRate = reorderRate
        self.corruptRate = corruptRate
        self.garbageRate = garbageRate
        self.ackDropRate = ackDropRate
        self.disconnectAfterPackets = disconnectAfterPackets
        self.packetDelay = packetDelay
    }

    public static let none = FaultPlan()
}
