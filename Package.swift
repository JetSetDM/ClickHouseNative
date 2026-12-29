// swift-tools-version: 6.0

import PackageDescription

let package = Package(
    name: "ClickHouseNative",
    platforms: [
        .macOS(.v15),
        .iOS(.v18),
        .tvOS(.v18),
        .watchOS(.v11),
        .visionOS(.v2)
    ],
    products: [
        .library(name: "ClickHouseNative", targets: ["ClickHouseNative"])
    ],
    dependencies: [
        .package(url: "https://github.com/apple/swift-nio.git", from: "2.81.0"),
        .package(url: "https://github.com/apple/swift-nio-ssl.git", from: "2.30.0"),
        .package(url: "https://github.com/apple/swift-log.git", from: "1.5.0")
    ],
    targets: [
        .target(name: "CClickHouseLZ4", exclude: ["lz4"]),
        .target(
            name: "ClickHouseNative",
            dependencies: [
                "CClickHouseLZ4",
                .product(name: "Logging", package: "swift-log"),
                .product(name: "NIOCore", package: "swift-nio"),
                .product(name: "NIOPosix", package: "swift-nio"),
                .product(name: "NIOSSL", package: "swift-nio-ssl")
            ]
        ),
        .executableTarget(name: "ClickHouseNativeSample", dependencies: ["ClickHouseNative"], path: "Sample"),
        .executableTarget(name: "ClickHouseNativeBench", dependencies: ["ClickHouseNative"], path: "Bench"),
        .testTarget(
            name: "ClickHouseNativeTests",
            dependencies: [
                "ClickHouseNative",
                .product(name: "Logging", package: "swift-log"),
                .product(name: "NIOCore", package: "swift-nio"),
                .product(name: "NIOPosix", package: "swift-nio")
            ]
        )
    ]
)
