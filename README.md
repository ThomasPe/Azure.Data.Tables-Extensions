# Azure.Data.Tables Extensions
Extensions for the Azure.Data.Tables library to easier access &amp; manipulate data inside Azure Table Storage.

With the CSV package you can easily import and export data from Azure Table Storage to CSV files. With the JSON package you can do the same using newline-delimited JSON (NDJSON).

## NOTE
If you use this code for backups, please test both export and import functionality and verify that the data is correct. I am not responsible for any data loss.

**A backup that you didn't test is not a backup.**

## NuGet
[![Nuget](https://img.shields.io/nuget/v/Medienstudio.Azure.Data.Tables.Extensions?label=Medienstudio.Azure.Data.Tables.Extensions%20on%20NuGet)](https://www.nuget.org/packages/Medienstudio.Azure.Data.Tables.Extensions/)

[![Nuget](https://img.shields.io/nuget/v/Medienstudio.Azure.Data.Tables.CSV?label=Medienstudio.Azure.Data.Tables.CSV%20on%20NuGet)](https://www.nuget.org/packages/Medienstudio.Azure.Data.Tables.CSV/)

[![Nuget](https://img.shields.io/nuget/v/Medienstudio.Azure.Data.Tables.JSON?label=Medienstudio.Azure.Data.Tables.JSON%20on%20NuGet)](https://www.nuget.org/packages/Medienstudio.Azure.Data.Tables.JSON/)

Releases are managed by [release-please](https://github.com/googleapis/release-please): pushes to `main` update a release pull request with the next semver version (derived from [Conventional Commits](https://www.conventionalcommits.org/)) and changelog; merging that PR tags the release and publishes all packages to NuGet.

## Querying

```csharp
using Azure.Data.Tables;
using Medienstudio.Azure.Data.Tables.Extensions;

TableServiceClient tableServiceClient = new(connectionString);
TableClient tableClient = tableServiceClient.GetTableClient("tablename");

// Get all rows from the table
List<TableEntity> entities = await tableClient.GetAllEntitiesAsync<TableEntity>();  

// Get all rows by PartitionKey
List<TableEntity> entities = await tableClient.GetAllEntitiesByPartitionKeyAsync<TableEntity>("MyPartitionKey");

// Get all rows by RowKey
List<TableEntity> entities = await tableClient.GetAllEntitiesByRowKeyAsync<TableEntity>("MyRowKey");

// Get all entites where a column starts with a specific value
List<TableEntity> entities = await _tableClient.GetAllEntitiesStartingWithAsync<TableEntity>("MyColumn", "abc");

// Get first entity in table (smallest PartitionKey + RowKey)
TableEntity entity = await tableClient.GetFirstEntityAsync<TableEntity>();

// Add list of entites (with auto-batching)
List<TableEntity> entities = new(){...};
await tableClient.AddEntitiesAsync(entities);

// Delete all rows from the table
await tableClient.DeleteAllEntitiesAsync();

// Delete all rows by PartitionKey
await _tableClient.DeleteAllEntitiesByPartitionKeyAsync("123");

// Create a table if it does not exists without throwing a hidden Exception that Application Insights will track
await tableServiceClient.CreateTableIfNotExistsSafeAsync(tableName);

// Count all rows in the table
int count = await _tableClient.CountEntitiesAsync();
// Count all rows by PartitionKey
int count2 = await _tableClient.CountEntitiesAsync(partitionKey: "MyPartitionKey");
```

## CSV Export / Import

The CSV package aims support Azure Table Storage data import & export support for CSV exactly as the Azure Storage Explorer and the old Azure CLI v7 does it. Therefore exported files should be importable by the Azure Storage Explorer and the package can also read exports from ASE. 

```csharp
using Azure.Data.Tables;
using Microsoft.Extensions.Logging;
using Medienstudio.Azure.Data.Tables.CSV;

TableServiceClient tableServiceClient = new(connectionString);
TableClient tableClient = tableServiceClient.GetTableClient("tablename");

// Export all rows from the table to a CSV file
using StreamWriter writer = File.CreateText("test.csv");
await _tableClient.ExportCSVAsync(writer);

// Export all rows as CSV to Azure BLob Storage
BlobContainerClient containerClient = new(BlobConnectionString, "testcontainer");
var blobClient = containerClient.GetBlobClient("test.csv");
var stream = await blobClient.OpenWriteAsync(true, new BlobOpenWriteOptions() { HttpHeaders = new BlobHttpHeaders { ContentType = "text/csv" } });
using StreamWriter writer = new(stream);
await _tableClient.ExportCSVAsync(writer);

// Import all rows from a CSV file to the table
using StreamReader reader = new("test.csv");
await _tableClient.ImportCSVAsync(reader);

// Optional: pass ILogger / ILogger<T> for structured operational logs
ILogger logger = loggerFactory.CreateLogger("TablesCsv");
await _tableClient.ExportCSVWithLoggingAsync(writer, logger);
await _tableClient.ImportCSVAsync(reader, logger);
```

### ASP.NET Core DI logging example

```csharp
public class TableBackupService(TableClient tableClient, ILogger<TableBackupService> logger)
{
    public async Task BackupAsync(string path)
    {
        using StreamWriter writer = File.CreateText(path);
        await tableClient.ExportCSVWithLoggingAsync(writer, logger);
    }

    public async Task RestoreAsync(string path)
    {
        using StreamReader reader = new(path);
        await tableClient.ImportCSVAsync(reader, logger);
    }
}
```

## JSON Export / Import

The JSON package exports and imports Azure Table Storage data as newline-delimited JSON (NDJSON): one self-describing JSON object per row. Unlike CSV, no fixed column schema is required, since each line only needs to describe its own row's properties.

```csharp
using Azure.Data.Tables;
using Medienstudio.Azure.Data.Tables.JSON;

TableServiceClient tableServiceClient = new(connectionString);
TableClient tableClient = tableServiceClient.GetTableClient("tablename");

// Export all rows from the table to an NDJSON file
using StreamWriter writer = File.CreateText("test.ndjson");
await tableClient.ExportJSONAsync(writer);

// Import all rows from an NDJSON file to the table
using StreamReader reader = new("test.ndjson");
await tableClient.ImportJSONAsync(reader);
```

By default the import fails if a row already exists. To repeat an interrupted import, or to import into a table that already contains some of the rows, pass an upsert action: `await tableClient.ImportJSONAsync(reader, TableTransactionActionType.UpsertReplace);`.
