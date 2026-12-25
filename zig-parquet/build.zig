const std = @import("std");
const zon = @import("build.zig.zon");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const codecs_str = b.option(
        []const u8,
        "codecs",
        "Compression codecs (default: all). Values: all, c-only, none, zig-only, or comma-separated list of: c-zstd,zstd,c-snappy,snappy,c-gzip,gzip,c-lz4,lz4,c-brotli,brotli",
    ) orelse "all";

    const codecs = parseCodecs(codecs_str);

    const build_options = buildOptions(b, codecs, .{});

    const deps = resolveDeps(b, codecs);

    // The module that Zig projects import
    const parquet_mod = b.addModule("parquet", .{
        .root_source_file = b.path("src/lib.zig"),
        .target = target,
        .optimize = optimize,
    });
    parquet_mod.addImport("build_options", build_options.createModule());
    configureCodecs(parquet_mod, deps, b);

    // Static library with the C ABI. Any linker takes it: gcc and clang link executables as PIE,
    // which needs position-independent code, and have no copy of Zig's compiler runtime.
    const lib_mod = b.createModule(.{
        .root_source_file = b.path("src/lib.zig"),
        .target = target,
        .optimize = optimize,
        .pic = true,
    });
    lib_mod.addImport("build_options", build_options.createModule());
    configureCodecs(lib_mod, deps, b);
    const lib = b.addLibrary(.{ .name = "parquet", .root_module = lib_mod });
    lib.bundle_compiler_rt = true;
    b.installArtifact(lib);

    // C API shared library (opt-in)
    const c_api = b.option(bool, "c_api", "Build shared library with C ABI exports") orelse false;
    if (c_api) {
        const capi_mod = b.addModule("parquet_capi", .{
            .root_source_file = b.path("src/lib.zig"),
            .target = target,
            .optimize = optimize,
        });
        capi_mod.addImport("build_options", build_options.createModule());

        const capi_lib = b.addLibrary(.{
            .name = "parquet_capi",
            .root_module = capi_mod,
            .linkage = .dynamic,
        });

        configureCodecs(capi_lib.root_module, deps, b);

        b.installArtifact(capi_lib);
        capi_lib.root_module.addIncludePath(b.path("src/api/c"));
        b.installFile("src/api/c/libparquet.h", "include/libparquet.h");
    }

    // WASM/WASI library (opt-in)
    const wasm_wasi = b.option(bool, "wasm_wasi", "Build WASM library for wasm32-wasi") orelse false;
    if (wasm_wasi) {
        const wasi_lib = addWasm(b, "parquet_wasi", .wasi, optimize, codecs);

        configureCodecs(wasi_lib.root_module, deps, b);

        b.installArtifact(wasi_lib);
    }

    // WASM freestanding library (opt-in, always no codecs)
    const wasm_freestanding = b.option(bool, "wasm_freestanding", "Build WASM library for wasm32-freestanding (no compression)") orelse false;
    if (wasm_freestanding) {
        b.installArtifact(addWasm(b, "parquet_freestanding", .freestanding, optimize, .none));
    }

    // Unit tests
    const test_mod = b.addModule("parquet_test", .{
        .root_source_file = b.path("src/lib.zig"),
        .target = target,
        .optimize = optimize,
    });
    test_mod.addImport("build_options", build_options.createModule());

    // The tests compare the C header's declarations with the Zig API (src/tests/c_header_test.zig).
    // Translating the header also fails the build when it is not valid C.
    const c_header = b.addTranslateC(.{
        .root_source_file = b.path("src/api/c/libparquet.h"),
        .target = target,
        .optimize = optimize,
    });
    test_mod.addImport("c_libparquet", c_header.createModule());

    const test_filters = b.option([]const []const u8, "test-filter", "Run only the tests whose name contains this text") orelse &.{};
    const lib_unit_tests = b.addTest(.{
        .root_module = test_mod,
        .filters = test_filters,
    });

    configureCodecs(lib_unit_tests.root_module, deps, b);

    const run_lib_unit_tests = b.addRunArtifact(lib_unit_tests);

    const check_test_files = b.addSystemCommand(&.{
        "sh", "-c",
        \\test -f ../test-files-arrow/basic/basic_types_plain_uncompressed.parquet || {
        \\  echo ""
        \\  echo "ERROR: Test files not found."
        \\  echo "Generate them first:  cd test-files-arrow && uv run python generate.py"
        \\  echo ""
        \\  exit 1
        \\}
    });
    run_lib_unit_tests.step.dependOn(&check_test_files.step);

    const test_step = b.step("test", "Run unit tests");
    test_step.dependOn(&run_lib_unit_tests.step);

    // The library with `enable_geospatial` off: the writer keeps no geospatial statistics and writes no GeoParquet footer
    // (src/tests/no_geospatial_test.zig, which runs over this module only).
    const no_geo_options = buildOptions(b, .none, .{ .geospatial = false });
    const no_geo_lib = b.createModule(.{ .root_source_file = b.path("src/lib.zig"), .target = target, .optimize = optimize });
    no_geo_lib.addImport("build_options", no_geo_options.createModule());
    const no_geo_test_mod = b.createModule(.{ .root_source_file = b.path("src/tests/no_geospatial_test.zig"), .target = target, .optimize = optimize });
    no_geo_test_mod.addImport("parquet", no_geo_lib);
    const no_geo_tests = b.addTest(.{ .root_module = no_geo_test_mod, .filters = test_filters });
    test_step.dependOn(&b.addRunArtifact(no_geo_tests).step);

    // WASM smoke test: compile both WASM targets (no codecs) to verify exports link
    const wasm_smoke_step = b.step("wasm-smoke", "Verify WASM targets compile and link");
    wasm_smoke_step.dependOn(&addWasm(b, "parquet_wasi_smoke", .wasi, optimize, .none).step);
    wasm_smoke_step.dependOn(&addWasm(b, "parquet_free_smoke", .freestanding, optimize, .none).step);
}

/// The `build_options` import of one build of the library.
fn buildOptions(
    b: *std.Build,
    codecs: Codecs,
    features: struct { wasm_exports: bool = false, geospatial: bool = true },
) *std.Build.Step.Options {
    const options = b.addOptions();
    inline for (codec_names) |codec| {
        const c = @field(codecs, codec);
        const zig = @field(codecs, "zig_" ++ codec);
        options.addOption(bool, "enable_" ++ codec, c);
        options.addOption(bool, "enable_zig_" ++ codec, zig);
        options.addOption(bool, "supports_" ++ codec, c or zig);
    }
    options.addOption(bool, "wasm_exports", features.wasm_exports);
    options.addOption(bool, "enable_geospatial", features.geospatial);
    options.addOption([]const u8, "version", zon.version);
    return options;
}

/// A wasm32 library with the C ABI exports. The module and the artifact are both `name`.
/// The caller adds the C sources of `codecs`.
fn addWasm(
    b: *std.Build,
    name: []const u8,
    os_tag: std.Target.Os.Tag,
    optimize: std.builtin.OptimizeMode,
    codecs: Codecs,
) *std.Build.Step.Compile {
    const module = b.addModule(name, .{
        .root_source_file = b.path("src/lib.zig"),
        .target = b.resolveTargetQuery(.{ .cpu_arch = .wasm32, .os_tag = os_tag }),
        .optimize = optimize,
    });
    module.addImport("build_options", buildOptions(b, codecs, .{ .wasm_exports = true }).createModule());

    const exe = b.addExecutable(.{ .name = name, .root_module = module });
    exe.entry = .disabled;
    exe.rdynamic = true;
    return exe;
}

// =========================================================================
// Codec configuration
// =========================================================================

const Codecs = struct {
    zstd: bool, // C libzstd (opt-in via c-only or explicit codec name)
    zig_zstd: bool, // pure Zig zstd
    snappy: bool, // C++ snappy (opt-in via c-only or explicit codec name)
    zig_snappy: bool, // pure Zig snappy
    gzip: bool, // C zlib (opt-in via c-only or explicit codec name)
    zig_gzip: bool, // pure Zig gzip
    lz4: bool, // C lz4 (opt-in via c-only or explicit codec name)
    zig_lz4: bool, // pure Zig lz4
    brotli: bool, // C brotli (opt-in via c-only or explicit codec name)
    zig_brotli: bool, // pure Zig brotli

    const none: Codecs = .{ .zstd = false, .zig_zstd = false, .snappy = false, .zig_snappy = false, .gzip = false, .zig_gzip = false, .lz4 = false, .zig_lz4 = false, .brotli = false, .zig_brotli = false };

    fn anyC(self: Codecs) bool {
        return self.zstd or self.snappy or self.gzip or self.lz4 or self.brotli;
    }
};

const codec_names = .{ "zstd", "snappy", "gzip", "lz4", "brotli" };

/// `all`, `c-only`, `zig-only`, or a list of names: `<codec>` for the Zig implementation,
/// `c-<codec>` for the C one. Any other word selects nothing, as `none` does.
fn parseCodecs(str: []const u8) Codecs {
    const all = std.mem.eql(u8, str, "all");
    const all_c = all or std.mem.eql(u8, str, "c-only");
    const all_zig = all or std.mem.eql(u8, str, "zig-only");
    var codecs: Codecs = .none;
    inline for (codec_names) |codec| {
        @field(codecs, codec) = all_c or containsCodec(str, "c-" ++ codec);
        @field(codecs, "zig_" ++ codec) = all_zig or containsCodec(str, codec);
    }
    return codecs;
}

fn containsCodec(csv: []const u8, name: []const u8) bool {
    var iter = std.mem.splitScalar(u8, csv, ',');
    while (iter.next()) |token| {
        const trimmed = std.mem.trim(u8, token, " ");
        if (std.mem.eql(u8, trimmed, name)) return true;
    }
    return false;
}

const Deps = struct {
    lz4: ?*std.Build.Dependency,
    brotli: ?*std.Build.Dependency,
    snappy: ?*std.Build.Dependency,
    zstd: ?*std.Build.Dependency,
    zlib: ?*std.Build.Dependency,
    codecs: Codecs,
};

fn resolveDeps(b: *std.Build, codecs: Codecs) Deps {
    return .{
        .lz4 = if (codecs.lz4) b.lazyDependency("lz4", .{}) else null,
        .brotli = if (codecs.brotli) b.lazyDependency("brotli", .{}) else null,
        .snappy = if (codecs.snappy) b.lazyDependency("snappy", .{}) else null,
        .zstd = if (codecs.zstd) b.lazyDependency("zstd", .{}) else null,
        .zlib = if (codecs.gzip) b.lazyDependency("zlib", .{}) else null,
        .codecs = codecs,
    };
}

/// Translates `src/core/compress/c/<name>.h` to Zig and adds it to `module` as the import
/// `c_<name>`. Zig 0.17 removed `@cImport`; C headers are translated by the build system.
fn addCImport(
    b: *std.Build,
    module: *std.Build.Module,
    comptime name: []const u8,
    include_paths: []const std.Build.LazyPath,
) void {
    const translate = b.addTranslateC(.{
        .root_source_file = b.path("src/core/compress/c/" ++ name ++ ".h"),
        .target = module.resolved_target.?,
        .optimize = module.optimize.?,
    });
    for (include_paths) |path| translate.addIncludePath(path);
    module.addImport("c_" ++ name, translate.createModule());
}

fn configureCodecs(module: *std.Build.Module, deps: Deps, b: *std.Build) void {
    if (!deps.codecs.anyC()) return;

    if (deps.lz4) |dep| {
        module.addIncludePath(dep.path("lib"));
        addCImport(b, module, "lz4", &.{dep.path("lib")});
        module.addCSourceFile(.{
            .file = dep.path("lib/lz4.c"),
            .flags = &.{"-DXXH_NAMESPACE=LZ4_"},
        });
    }

    if (deps.brotli) |dep| {
        module.addIncludePath(dep.path("c/include"));
        addCImport(b, module, "brotli", &.{dep.path("c/include")});
        for (brotli_common_sources ++ brotli_dec_sources ++ brotli_enc_sources) |src| {
            module.addCSourceFile(.{ .file = dep.path(src), .flags = &.{} });
        }
    }

    if (deps.snappy) |dep| {
        module.addIncludePath(dep.path(""));
        module.addIncludePath(b.path("src/core/compress"));
        addCImport(b, module, "snappy", &.{ dep.path(""), b.path("src/core/compress") });
        for (snappy_sources) |src| {
            module.addCSourceFile(.{
                .file = dep.path(src),
                .flags = &.{ "-std=c++11", "-DNDEBUG", "-fno-exceptions" },
            });
        }
        module.link_libcpp = true;
    }

    if (deps.zstd) |dep| {
        module.addIncludePath(dep.path("lib"));
        addCImport(b, module, "zstd", &.{dep.path("lib")});
        for (zstd_common_sources ++ zstd_compress_sources ++ zstd_decompress_sources) |src| {
            module.addCSourceFile(.{ .file = dep.path(src), .flags = zstd_flags });
        }
    }

    if (deps.zlib) |dep| {
        module.addIncludePath(dep.path(""));
        addCImport(b, module, "gzip", &.{dep.path("")});
        for (zlib_sources) |src| {
            module.addCSourceFile(.{ .file = dep.path(src), .flags = &.{} });
        }
    }

    module.link_libc = true;
}

// =========================================================================
// C source file lists
// =========================================================================

const brotli_common_sources = &[_][]const u8{
    "c/common/constants.c",
    "c/common/context.c",
    "c/common/dictionary.c",
    "c/common/platform.c",
    "c/common/shared_dictionary.c",
    "c/common/transform.c",
};

const brotli_dec_sources = &[_][]const u8{
    "c/dec/bit_reader.c",
    "c/dec/decode.c",
    "c/dec/huffman.c",
    "c/dec/prefix.c",
    "c/dec/state.c",
    "c/dec/static_init.c",
};

const brotli_enc_sources = &[_][]const u8{
    "c/enc/backward_references.c",
    "c/enc/backward_references_hq.c",
    "c/enc/bit_cost.c",
    "c/enc/block_splitter.c",
    "c/enc/brotli_bit_stream.c",
    "c/enc/cluster.c",
    "c/enc/command.c",
    "c/enc/compound_dictionary.c",
    "c/enc/compress_fragment.c",
    "c/enc/compress_fragment_two_pass.c",
    "c/enc/dictionary_hash.c",
    "c/enc/encode.c",
    "c/enc/encoder_dict.c",
    "c/enc/entropy_encode.c",
    "c/enc/fast_log.c",
    "c/enc/histogram.c",
    "c/enc/literal_cost.c",
    "c/enc/memory.c",
    "c/enc/metablock.c",
    "c/enc/static_dict.c",
    "c/enc/static_dict_lut.c",
    "c/enc/static_init.c",
    "c/enc/utf8_util.c",
};

const snappy_sources = &[_][]const u8{
    "snappy.cc",
    "snappy-c.cc",
    "snappy-sinksource.cc",
    "snappy-stubs-internal.cc",
};

const zstd_flags: []const []const u8 = &.{"-DZSTD_DISABLE_ASM"};

const zstd_common_sources = &[_][]const u8{
    "lib/common/debug.c",
    "lib/common/entropy_common.c",
    "lib/common/error_private.c",
    "lib/common/fse_decompress.c",
    "lib/common/pool.c",
    "lib/common/threading.c",
    "lib/common/xxhash.c",
    "lib/common/zstd_common.c",
};

const zstd_compress_sources = &[_][]const u8{
    "lib/compress/fse_compress.c",
    "lib/compress/hist.c",
    "lib/compress/huf_compress.c",
    "lib/compress/zstd_compress.c",
    "lib/compress/zstd_compress_literals.c",
    "lib/compress/zstd_compress_sequences.c",
    "lib/compress/zstd_compress_superblock.c",
    "lib/compress/zstd_double_fast.c",
    "lib/compress/zstd_fast.c",
    "lib/compress/zstd_lazy.c",
    "lib/compress/zstd_ldm.c",
    "lib/compress/zstd_opt.c",
    "lib/compress/zstd_preSplit.c",
    "lib/compress/zstdmt_compress.c",
};

const zstd_decompress_sources = &[_][]const u8{
    "lib/decompress/huf_decompress.c",
    "lib/decompress/zstd_ddict.c",
    "lib/decompress/zstd_decompress.c",
    "lib/decompress/zstd_decompress_block.c",
};

const zlib_sources = &[_][]const u8{
    "adler32.c",
    "compress.c",
    "crc32.c",
    "deflate.c",
    "inffast.c",
    "inflate.c",
    "inftrees.c",
    "trees.c",
    "uncompr.c",
    "zutil.c",
};
