![Glacier.Polaris Banner](assets/banner.jpg)

# Glacier.Polaris

[![License: MIT](https://img.shields.io/badge/License-MIT-0891b2.svg)](LICENSE)
[![.NET 10+](https://img.shields.io/badge/.NET-10%2B-512bd4.svg)](https://dotnet.microsoft.com/)
[![Native AOT](https://img.shields.io/badge/Native%20AOT-Ready-brightgreen.svg)](https://learn.microsoft.com/dotnet/core/deploying/native-aot/)
[![NuGet Version](https://img.shields.io/nuget/v/Glacier.Polaris.svg)](https://www.nuget.org/packages/Glacier.Polaris/)
[![NuGet Downloads](https://img.shields.io/nuget/dt/Glacier.Polaris.svg)](https://www.nuget.org/packages/Glacier.Polaris/)
[![Website](https://img.shields.io/badge/Website-glaciersoftware.dev-06b6d4.svg)](https://glaciersoftware.dev/)
[![Glacier Ecosystem](https://img.shields.io/badge/Glacier-Ecosystem-0891b2.svg)](https://github.com/ian-cowley/Glacier.Ecosystem)

If you process tabular data in .NET—filtering millions of rows, joining tables, computing rolling windows, or transforming CSV, Parquet, and JSON files—`Glacier.Polaris` gives you an expressive, strongly typed DataFrame engine inspired by [Polars](https://github.com/pola-rs/polars) without leaving C# or shelling out to Python.

Under the hood, columns live in 64-byte aligned unmanaged buffers (`NativeMemoryOwner<T>`) with three-valued `KleeneBool` null bitmaps, a rule-based `QueryOptimizer` for predicate and projection pushdown, AVX-512/AVX2 and ARM64 NEON (`AdvSimd`/`Vector128`) SIMD compute kernels, and full Native AOT compatibility with zero runtime reflection.

![Glacier.Polaris Overview](assets/overview.jpg)

## Quick Start

Install from NuGet:

```bash
dotnet add package Glacier.Polaris
```

Filter and transform a CSV file lazily, or group and deduplicate rows in memory:

```csharp
using Glacier.Polaris;
using Glacier.Polaris.Data;

DataFrame result = await LazyFrame.ScanCsv("employees.csv")
    .Filter(e => Expr.Col("Salary") > 50_000)
    .WithColumns(
        (Expr.Col("Salary") * 1.1).Alias("SalaryWithBonus"),
        Expr.When(Expr.Col("Salary") > 80_000)
            .Then("Senior")
            .Otherwise("Junior")
            .Alias("Level")
    )
    .Select(Expr.Col("Name"), Expr.Col("SalaryWithBonus"), Expr.Col("Level"))
    .Collect();

using var df = new DataFrame(new ISeries[]
{
    Int32Series.FromValues("StoreId", new int?[] { 2, 1, 2, 1, 1 }),
    Utf8StringSeries.FromStrings("Category", new string?[] { "A", "B", "A", "B", null }),
    new Int32Series("Sales", new[] { 100, 250, 100, 400, 50 })
});

DataFrame unique = df.Unique(subset: new[] { "StoreId", "Category" }, maintainOrder: true);
DataFrame grouped = df.GroupBy("StoreId").Agg(("Sales", "sum"), ("Sales", "count"));
```

## Key Capabilities

| Area | What It Covers | Execution Edge |
| :--- | :--- | :--- |
| **Lazy Pipelines** | CSV, Parquet, NDJSON, JSON array, and Compact IPC scans | Predicate, projection, slice pushdown, and inner-join reordering |
| **Analytical Kernels** | `Inner`/`Left`/`Outer`/`Cross`/`AsOf`/`Semi`/`Anti` joins, hash `GroupBy`, `Pivot`, rolling/expanding/EWM windows | AVX-512, AVX2, and ARM64 NEON SIMD bitmasks, 8-bit LSD radix `ArgSort` |
| **Out-of-Core Scale** | Memory-mapped columns (`FromMmf`), streaming batches (`CollectStreaming`), external merge sort spill | Unmanaged 64B-aligned buffers without GC pinning pressure |
| **Platform & GPU** | Windows, Linux, and macOS (`.NET 10`); optional NVIDIA CUDA vector offload (`nvcuda`) | Automatic CPU SIMD fallback; zero external runtime needed |

## Benchmarks

### Cross-Machine 10M-Row Fleet Latency (One Line Per Machine)

Measured in `Release` on `10,000,000` `Int64` rows (`FilterKernels.Filter<long>` `v > 5M` and `ComputeKernels.Sum`, `.NET 10.0.15`/`10.0.16`):

| Machine & CPU | SIMD Path | 10M `Int64` Filter | 10M `Int64` Sum |
| :--- | :--- | ---: | ---: |
| **Apple M6** *(12C ARM64, 32 GiB UMA, macOS 27.3)* | ARM64 NEON (`Vector128` 2-phase bulk store) | **1.18 ms** *(min `1.07 ms`)* | **0.53 ms** *(min `0.49 ms`)* |
| **EVO-X1** *(Ryzen AI 9 HX 370 12C/24T, Fedora Linux)* | Zen 5 AVX-512 | **1.84 ms** *(min `1.78 ms`)* | **1.22 ms** *(min `0.97 ms`)* |
| **Host Laptop** *(Ryzen AI 9 HX 370 12C/24T, Win11)* | Zen 5 AVX-512 | **2.02 ms** *(min `1.91 ms`)* | **1.19 ms** *(min `1.02 ms`)* |
| **MinisForum64** *(Ryzen 9 6900HX 8C/16T, Win11)* | Zen 3+ AVX2 | **2.74 ms** *(min `2.68 ms`)* | **1.64 ms** *(min `1.61 ms`)* |
| **Beast** *(Ryzen 5 5500 6C/12T, Win11)* | Zen 3 AVX2 | **3.50 ms** *(min `3.15 ms`)* | **1.89 ms** *(min `1.76 ms`)* |

### Operation Breakdown (Ryzen AI 9 HX 370, Windows 11, `.NET 10.0.15`)

| Workload | Scope | Mean Latency | Notes |
| :--- | :--- | ---: | :--- |
| `ArgSort_Int32` (8-bit LSD radix) | 1M / 10M rows | **6.91 ms** / **59.28 ms** | vs `Array.Sort`: 60.52 ms / 606.29 ms |
| `Filter_Int32` (AVX-512 bitmask) | 1M / 10M rows | **0.70 ms** / **1.58 ms** | SIMD bitmask + compress |
| `GroupBy_Hash_Int32Sum` (1,000 keys) | 1M / 10M rows | **0.59 ms** / **2.07 ms** | Open-addressed hash fast path |
| `Join_Inner_SmallRight` (1,000 keys) | 1M / 10M rows | **0.78 ms** / **5.17 ms** | Left join (`N=1M`): **0.64 ms** |
| `RollingMean` (window = 5) | 1M / 10M rows | **0.78 ms** / **9.45 ms** | Sliding window reduction |
| Compact IPC v1 Write / Read | 100k x 3 cols | **5.97 ms** / **0.74 ms** | Parquet write/collect: **34.95 ms** / **7.31 ms** |

Reproduce with `dotnet run --project benchmarks/Glacier.Polaris.Benchmarks/Glacier.Polaris.Benchmarks.csproj -c Release`, and read the [full 62-operation benchmark report](docs/benchmarks.md).

## Go Deeper

- [Tutorial 01: Getting Started](docs/tutorials/01_getting_started.md) — build a console app and run eager and lazy DataFrame transforms
- [User Manual](docs/manual.md) — types, I/O readers and sinks, `Expr` catalog, joins, windows, MMF columns, and GPU math
- [Architecture](docs/architecture.md) — `NativeMemoryOwner<T>`, `ValidityMask` tail-bit invariants, Native AOT AST evaluation, and optimizer passes
- [Benchmarks](docs/benchmarks.md) — all 62 operation timings, file I/O round-trips, and CUDA vs CPU comparisons
- [Technical Audit Report](docs/REPORT.md) and [Changelog](CHANGELOG.md) — parity coverage and release history
- [Sample Web App](samples/Glacier.Polaris.SampleWebApp/Glacier.Polaris.SampleWebApp.csproj) — runnable ASP.NET example project

## Part of the Glacier Ecosystem

`Glacier.Polaris` serves as the columnar backbone across the [Glacier Ecosystem](https://github.com/ian-cowley/Glacier.Ecosystem), sharing memory buffers directly in-process with downstream query, serialization, and ML engines:

- [Glacier.Sql](https://github.com/ian-cowley/Glacier.Sql) — embedded T-SQL engine compiled into Polaris `LazyFrame` pipelines
- [Glacier.Formats](https://github.com/ian-cowley/Glacier.Formats) — zero-dependency Parquet v1, Snappy, and Compact Columnar IPC v1 codecs
- [Glacier.ML](https://github.com/ian-cowley/Glacier.ML) — zero-copy `FeatureMatrix` training directly on `Polaris` float columns
- [Glacier.Data](https://github.com/ian-cowley/Glacier.Data) — `PolarisDataFrameDataset` streaming directly into `Glacier.Tensor` training loops

## Credits & Support

Created by **Ian Cowley** — **[Glacier Software](https://glaciersoftware.dev/)** · MIT License ([LICENSE](LICENSE))  
Developed with Antigravity (Google DeepMind), Claude, and Cline/DeepSeek.

- **Website & Docs:** [glaciersoftware.dev](https://glaciersoftware.dev/)
- **All Repositories:** [github.com/ian-cowley](https://github.com/ian-cowley)
- **GitHub Sponsors:** [github.com/sponsors/ian-cowley](https://github.com/sponsors/ian-cowley)
- **Buy Me a Coffee:** [buymeacoffee.com/glaciersoftware](https://buymeacoffee.com/glaciersoftware)
