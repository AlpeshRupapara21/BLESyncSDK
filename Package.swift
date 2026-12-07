// swift-tools-version: 5.9
import PackageDescription

let package = Package(
    name: "BLESyncSDK",
    platforms: [.iOS(.v15), .macOS(.v12)],
    products: [
        .library(name: "BLESync", targets: ["BLESync"]),
        .library(name: "BLESyncSimulator", targets: ["BLESyncSimulator"]),
        .executable(name: "blesync-demo", targets: ["blesync-demo"]),
    ],
    targets: [
        .target(name: "BLESync"),
        .target(name: "BLESyncSimulator", dependencies: ["BLESync"]),
        .executableTarget(name: "blesync-demo", dependencies: ["BLESync", "BLESyncSimulator"]),
        .testTarget(name: "BLESyncTests", dependencies: ["BLESync", "BLESyncSimulator"]),
    ]
)
