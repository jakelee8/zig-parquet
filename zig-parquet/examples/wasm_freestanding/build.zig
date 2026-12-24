const std = @import("std");

pub fn build(b: *std.Build) void {
    const optimize = b.standardOptimizeOption(.{});

    // The WASM exports are compiled only into the package's own WASM artifacts.
    const parquet_dep = b.dependency("parquet", .{
        .optimize = optimize,
        .codecs = "none",
        .wasm_freestanding = true,
    });

    b.installArtifact(parquet_dep.artifact("parquet_freestanding"));
}
