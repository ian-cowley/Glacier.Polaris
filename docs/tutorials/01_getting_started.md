# Tutorial 01: Getting Started with Glacier.Polaris

This guide walks you through building a small `.NET 10` console app that creates an in-memory `DataFrame`, runs a lazy CSV pipeline, and aggregates grouped rows with `Glacier.Polaris`.

## Prerequisites

- [.NET 10 SDK](https://dotnet.microsoft.com/download)
- A terminal in your workspace directory

## Step 1: Create a Project and Install Glacier.Polaris

```bash
dotnet new console -n PolarisQuickstart
cd PolarisQuickstart
dotnet add package Glacier.Polaris
```

If you are working inside a local clone of `Glacier.Polaris`, reference the library project instead:

```bash
dotnet add reference ../Glacier.Polaris/src/Glacier.Polaris/Glacier.Polaris.csproj
```

## Step 2: Build and Group an In-Memory DataFrame

Replace `Program.cs` with an eager `DataFrame` example using strongly typed `ISeries` columns:

```csharp
using Glacier.Polaris;
using Glacier.Polaris.Data;

using var sales = new DataFrame(new ISeries[]
{
    Int32Series.FromValues("StoreId", new int?[] { 1, 2, 1, 2, 1 }),
    Utf8StringSeries.FromStrings("Region", new string?[] { "North", "South", "North", "South", null }),
    new Float64Series("Revenue", new[] { 120.50, 340.00, 85.25, 410.75, 60.00 })
});

DataFrame summary = sales
    .Filter(e => Expr.Col("Revenue") > 80.0)
    .GroupBy("StoreId")
    .Agg(("Revenue", "sum"), ("Revenue", "count"))
    .SortByEager(new[] { "StoreId" }, new[] { false });

Console.WriteLine(summary);
```

Run it with `dotnet run -c Release`. You should see two grouped store rows ordered by `StoreId`.

## Step 3: Run a Lazy CSV Pipeline

`LazyFrame` builds a query plan first so the optimizer can prune unused columns and push filters down before scanning disk:

```csharp
string csv = """
Name,Department,Salary
Alice,Engineering,115000
Bob,Support,48000
Carla,Engineering,94000
""";
File.WriteAllText("staff.csv", csv);

using DataFrame highEarners = await LazyFrame.ScanCsv("staff.csv")
    .Filter(e => Expr.Col("Salary") >= 80_000)
    .WithColumns((Expr.Col("Salary") * 1.1).Alias("AdjustedSalary"))
    .Select(Expr.Col("Name"), Expr.Col("AdjustedSalary"))
    .Collect();

Console.WriteLine($"Matched {highEarners.RowCount} rows.");
```

## Next Steps

- Explore joins, rolling windows, and `Expr` functions in the [User Manual](../manual.md).
- Read [Architecture](../architecture.md) to see how `NativeMemoryOwner<T>` and `QueryOptimizer` work.
- Inspect [Benchmarks](../benchmarks.md) or run `samples/Glacier.Polaris.SampleWebApp` for an ASP.NET integration example.
