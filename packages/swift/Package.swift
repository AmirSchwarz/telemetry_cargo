// swift-tools-version: 5.9
import PackageDescription

let package = Package(
    name: "Telemetrics",
    platforms: [.macOS(.v12), .iOS(.v15)],
    products: [.library(name: "Telemetry", targets: ["Telemetry"])],
    targets: [
        .systemLibrary(name: "CTelemetry"),
        .target(name: "Telemetry", dependencies: ["CTelemetry"])
    ]
)
