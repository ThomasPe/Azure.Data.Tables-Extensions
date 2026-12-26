using Azure.Data.Tables;
using CsvHelper;
using CsvHelper.Configuration;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace Medienstudio.Azure.Data.Tables.CSV;

/// <summary>
/// Provides extension methods for exporting and importing Azure Table Storage data as CSV.
/// </summary>
public static partial class Extensions
{
    const string TYPE_SUFFIX = "@type";
    const string ODATA_TYPE_SUFFIX = "@odata.type";
    const string EDM_PREFIX = "Edm.";
    const string SCHEMA_ROW_KEY = "csv-export-schema";
    const string SCHEMA_JSON_PROPERTY = "SchemaJson";
    const string SOURCE_TABLE_URI_PROPERTY = "SourceTableUri";
    const int MAX_TABLE_STRING_PROPERTY_SIZE = 64 * 1024;
    const int MAX_BATCH_SIZE = 100;
    static readonly string[] SYSTEM_PROPERTIES = ["PartitionKey", "RowKey", "Timestamp"];
    private static readonly DateTime MinAzureTableDateTimeUtc = new(1601, 1, 1, 0, 0, 0, DateTimeKind.Utc);
    private static readonly ILogger NullLogger = Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance;

    [GeneratedRegex(@"^[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}$")]
    private static partial Regex GuidPattern();

    [GeneratedRegex(@"^\d{4}-[01]\d-[0-3]\dT[0-2]\d:[0-5]\d:[0-5]\d(?:\.\d+)?(?:[+-][0-2]\d:[0-5]\d|Z)$")]
    private static partial Regex DateTimePattern();

    [GeneratedRegex(@"^[+-]?\d+$")]
    private static partial Regex IntegerPattern();

    [GeneratedRegex(@"^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$")]
    private static partial Regex DoublePattern();

    private static class LogEvents
    {
        public static readonly EventId CsvExportStarted = new(2000, nameof(CsvExportStarted));
        public static readonly EventId CsvExportCompleted = new(2001, nameof(CsvExportCompleted));
        public static readonly EventId CsvSchemaDiscoveryCompleted = new(2010, nameof(CsvSchemaDiscoveryCompleted));
        public static readonly EventId CsvImportStarted = new(2020, nameof(CsvImportStarted));
        public static readonly EventId CsvImportBatchSubmitting = new(2021, nameof(CsvImportBatchSubmitting));
        public static readonly EventId CsvImportBatchSubmitted = new(2022, nameof(CsvImportBatchSubmitted));
        public static readonly EventId CsvImportMissingHeader = new(2023, nameof(CsvImportMissingHeader));
        public static readonly EventId CsvImportTypeCoercionFailed = new(2024, nameof(CsvImportTypeCoercionFailed));
        public static readonly EventId CsvImportCompleted = new(2025, nameof(CsvImportCompleted));
        public static readonly EventId CsvImportInvalidColumn = new(2026, nameof(CsvImportInvalidColumn));
        public static readonly EventId CsvImportInvalidTimestamp = new(2027, nameof(CsvImportInvalidTimestamp));
        public static readonly EventId CsvStoredSchemaRetrieved = new(2030, nameof(CsvStoredSchemaRetrieved));
        public static readonly EventId CsvStoredSchemaStored = new(2031, nameof(CsvStoredSchemaStored));
    }


    /// <summary>
    /// Returns all rows in the table as CSV to the provided writer.
    /// </summary>
    /// <param name="tableClient">The authenticated TableClient.</param>
    /// <param name="writer">TextWriter instance that takes the serialized result.</param>
    /// <returns>A task representing the asynchronous export operation.</returns>
    public static async Task ExportCSVAsync(this TableClient tableClient, TextWriter writer)
    {
        await ExportCSVAsync(tableClient, writer, CsvExportOptions.Default, NullLogger).ConfigureAwait(false);
    }

    /// <summary>
    /// Returns all rows in the table as CSV to the provided writer with logging support.
    /// </summary>
    /// <param name="tableClient">The authenticated TableClient.</param>
    /// <param name="writer">TextWriter instance that takes the serialized result.</param>
    /// <param name="logger">Optional logger.</param>
    /// <returns>A task representing the asynchronous export operation.</returns>
    public static async Task ExportCSVWithLoggingAsync(this TableClient tableClient, TextWriter writer, ILogger? logger)
    {
        await ExportCSVAsync(tableClient, writer, CsvExportOptions.Default, logger).ConfigureAwait(false);
    }

    /// <summary>
    /// Returns all rows in the table as CSV to the provided writer using the specified export options.
    /// </summary>
    /// <param name="tableClient">The authenticated TableClient.</param>
    /// <param name="writer">TextWriter instance that takes the serialized result.</param>
    /// <param name="options">Options controlling CSV formatting and included columns.</param>
    /// <param name="logger">Optional logger.</param>
    /// <returns>A task representing the asynchronous export operation.</returns>
    [OverloadResolutionPriority(-1)]
    public static async Task ExportCSVAsync(this TableClient tableClient, TextWriter writer, CsvExportOptions options, ILogger? logger = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        logger ??= NullLogger;

        CsvExportSchema schema = await tableClient.GetCSVExportSchemaAsync(logger).ConfigureAwait(false);
        await tableClient.ExportCSVAsync(writer, schema, options, logger).ConfigureAwait(false);
    }

    /// <summary>
    /// Returns the CSV export schema discovered from all entities in the table.
    /// </summary>
    /// <param name="tableClient">The authenticated TableClient.</param>
    /// <returns>The non-system properties in the order they are first encountered.</returns>
    public static async Task<CsvExportSchema> GetCSVExportSchemaAsync(this TableClient tableClient)
    {
        return await GetCSVExportSchemaAsync(tableClient, NullLogger).ConfigureAwait(false);
    }

    /// <summary>
    /// Returns the CSV export schema discovered from all entities in the table with logging support.
    /// </summary>
    /// <param name="tableClient">The authenticated TableClient.</param>
    /// <param name="logger">Optional logger.</param>
    /// <returns>The non-system properties in the order they are first encountered.</returns>
    public static async Task<CsvExportSchema> GetCSVExportSchemaAsync(this TableClient tableClient, ILogger? logger)
    {
        logger ??= NullLogger;
        HashSet<string> knownProperties = new(StringComparer.Ordinal);
        List<string> properties = [];
        int rowsScanned = 0;

        await foreach (TableEntity row in tableClient.QueryAsync<TableEntity>())
        {
            rowsScanned++;
            AddProperties(row, knownProperties, properties);
        }

        logger.LogInformation(LogEvents.CsvSchemaDiscoveryCompleted, "Discovered CSV export schema for table {TableName}. Rows scanned: {RowsScanned}, properties discovered: {PropertyCount}.", tableClient.Name, rowsScanned, properties.Count);

        return new CsvExportSchema(properties);
    }

    /// <summary>
    /// Gets a previously stored CSV export schema for this table.
    /// </summary>
    /// <param name="tableClient">The source table.</param>
    /// <param name="metadataTableClient">A separate table that stores CSV export schemas.</param>
    /// <returns>The stored schema, or <see langword="null"/> when no schema has been stored.</returns>
    /// <exception cref="InvalidOperationException">The metadata table is the source table, or the stored schema is invalid.</exception>
    public static async Task<CsvExportSchema?> GetStoredCSVExportSchemaAsync(this TableClient tableClient, TableClient metadataTableClient)
    {
        return await GetStoredCSVExportSchemaAsync(tableClient, metadataTableClient, NullLogger).ConfigureAwait(false);
    }

    /// <summary>
    /// Gets a previously stored CSV export schema for this table with logging support.
    /// </summary>
    /// <param name="tableClient">The source table.</param>
    /// <param name="metadataTableClient">A separate table that stores CSV export schemas.</param>
    /// <param name="logger">Optional logger.</param>
    /// <returns>The stored schema, or <see langword="null"/> when no schema has been stored.</returns>
    /// <exception cref="InvalidOperationException">The metadata table is the source table, or the stored schema is invalid.</exception>
    public static async Task<CsvExportSchema?> GetStoredCSVExportSchemaAsync(this TableClient tableClient, TableClient metadataTableClient, ILogger? logger)
    {
        logger ??= NullLogger;
        EnsureSeparateMetadataTable(tableClient, metadataTableClient);

        global::Azure.NullableResponse<TableEntity> response = await metadataTableClient.GetEntityIfExistsAsync<TableEntity>(GetSchemaPartitionKey(tableClient), SCHEMA_ROW_KEY);
        if (!response.HasValue)
        {
            logger.LogInformation(LogEvents.CsvStoredSchemaRetrieved, "No stored CSV export schema found for table {TableName}.", tableClient.Name);
            return null;
        }

        TableEntity metadata = response.Value!;
        string? schemaJson = metadata.GetString(SCHEMA_JSON_PROPERTY);
        if (string.IsNullOrEmpty(schemaJson))
        {
            throw new InvalidOperationException("The stored CSV export schema is missing its property list.");
        }

        try
        {
            string[]? properties = JsonSerializer.Deserialize<string[]>(schemaJson);
            CsvExportSchema result = properties is null
                ? throw new InvalidOperationException("The stored CSV export schema has an invalid property list.")
                : new CsvExportSchema(properties);
            logger.LogInformation(LogEvents.CsvStoredSchemaRetrieved, "Retrieved stored CSV export schema for table {TableName}. Property count: {PropertyCount}.", tableClient.Name, result.Properties.Count);
            return result;
        }
        catch (JsonException exception)
        {
            throw new InvalidOperationException("The stored CSV export schema has an invalid property list.", exception);
        }
        catch (ArgumentException exception)
        {
            throw new InvalidOperationException("The stored CSV export schema has an invalid property list.", exception);
        }
    }

    /// <summary>
    /// Stores a CSV export schema for this table.
    /// </summary>
    /// <param name="tableClient">The source table.</param>
    /// <param name="metadataTableClient">A separate table that stores CSV export schemas.</param>
    /// <param name="schema">The schema to store.</param>
    /// <returns>A task that represents the asynchronous store operation.</returns>
    /// <exception cref="ArgumentException">The serialized schema exceeds the Azure Table Storage string property limit.</exception>
    /// <exception cref="InvalidOperationException">The metadata table is the source table.</exception>
    public static async Task StoreCSVExportSchemaAsync(this TableClient tableClient, TableClient metadataTableClient, CsvExportSchema schema)
    {
        await StoreCSVExportSchemaAsync(tableClient, metadataTableClient, schema, NullLogger).ConfigureAwait(false);
    }

    /// <summary>
    /// Stores a CSV export schema for this table with logging support.
    /// </summary>
    /// <param name="tableClient">The source table.</param>
    /// <param name="metadataTableClient">A separate table that stores CSV export schemas.</param>
    /// <param name="schema">The schema to store.</param>
    /// <param name="logger">Optional logger.</param>
    /// <returns>A task that represents the asynchronous store operation.</returns>
    /// <exception cref="ArgumentException">The serialized schema exceeds the Azure Table Storage string property limit.</exception>
    /// <exception cref="InvalidOperationException">The metadata table is the source table.</exception>
    public static async Task StoreCSVExportSchemaAsync(this TableClient tableClient, TableClient metadataTableClient, CsvExportSchema schema, ILogger? logger)
    {
        logger ??= NullLogger;
        EnsureSeparateMetadataTable(tableClient, metadataTableClient);
        ArgumentNullException.ThrowIfNull(schema);

        string schemaJson = JsonSerializer.Serialize(schema.Properties);
        if (Encoding.UTF8.GetByteCount(schemaJson) > MAX_TABLE_STRING_PROPERTY_SIZE)
        {
            throw new ArgumentException("The serialized CSV export schema exceeds the Azure Table Storage string property limit.", nameof(schema));
        }

        TableEntity entity = new(GetSchemaPartitionKey(tableClient), SCHEMA_ROW_KEY)
        {
            [SCHEMA_JSON_PROPERTY] = schemaJson,
            [SOURCE_TABLE_URI_PROPERTY] = tableClient.Uri.AbsoluteUri
        };

        await metadataTableClient.UpsertEntityAsync(entity, TableUpdateMode.Replace);
        logger.LogInformation(LogEvents.CsvStoredSchemaStored, "Stored CSV export schema for table {TableName}. Property count: {PropertyCount}.", tableClient.Name, schema.Properties.Count);
    }

    /// <summary>
    /// Returns all rows in the table as CSV to the provided writer after buffering them in memory.
    /// </summary>
    /// <param name="tableClient">The authenticated TableClient.</param>
    /// <param name="writer">TextWriter instance that takes the serialized result.</param>
    /// <returns>A task representing the asynchronous export operation.</returns>
    /// <remarks>Use this method only when the table fits comfortably in memory. It queries the table once and buffers every entity before writing.</remarks>
    public static async Task ExportCSVInMemoryAsync(this TableClient tableClient, TextWriter writer)
    {
        await ExportCSVInMemoryAsync(tableClient, writer, CsvExportOptions.Default, NullLogger).ConfigureAwait(false);
    }

    /// <summary>
    /// Returns all rows in the table as CSV to the provided writer after buffering them in memory with logging support.
    /// </summary>
    /// <param name="tableClient">The authenticated TableClient.</param>
    /// <param name="writer">TextWriter instance that takes the serialized result.</param>
    /// <param name="logger">Optional logger.</param>
    /// <returns>A task representing the asynchronous export operation.</returns>
    /// <remarks>Use this method only when the table fits comfortably in memory. It queries the table once and buffers every entity before writing.</remarks>
    public static async Task ExportCSVInMemoryAsync(this TableClient tableClient, TextWriter writer, ILogger? logger)
    {
        await ExportCSVInMemoryAsync(tableClient, writer, CsvExportOptions.Default, logger).ConfigureAwait(false);
    }

    /// <summary>
    /// Returns all rows in the table as CSV to the provided writer after buffering them in memory using the specified export options.
    /// </summary>
    /// <param name="tableClient">The authenticated TableClient.</param>
    /// <param name="writer">TextWriter instance that takes the serialized result.</param>
    /// <param name="options">Options controlling CSV formatting and included columns.</param>
    /// <param name="logger">Optional logger.</param>
    /// <returns>A task representing the asynchronous export operation.</returns>
    /// <remarks>Use this method only when the table fits comfortably in memory. It queries the table once and buffers every entity before writing.</remarks>
    [OverloadResolutionPriority(-1)]
    public static async Task ExportCSVInMemoryAsync(this TableClient tableClient, TextWriter writer, CsvExportOptions options, ILogger? logger = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        logger ??= NullLogger;

        Stopwatch stopwatch = Stopwatch.StartNew();
        List<TableEntity> rows = [];
        await foreach (TableEntity row in tableClient.QueryAsync<TableEntity>())
        {
            rows.Add(row);
        }

        CsvExportSchema schema = CreateCSVExportSchema(rows);
        WriteCSV(writer, schema, rows, options);
        stopwatch.Stop();
        logger.LogInformation(LogEvents.CsvExportCompleted, "Completed in-memory CSV export for table {TableName}. Rows exported: {RowCount}, schema properties: {PropertyCount}, durationMs: {DurationMs}.", tableClient.Name, rows.Count, schema.Properties.Count, stopwatch.ElapsedMilliseconds);
    }

    /// <summary>
    /// Returns all rows in the table as CSV to the provided writer using the supplied schema.
    /// </summary>
    /// <param name="tableClient">The authenticated TableClient.</param>
    /// <param name="writer">TextWriter instance that takes the serialized result.</param>
    /// <param name="schema">The non-system properties to include in the CSV export.</param>
    /// <returns>A task representing the asynchronous export operation.</returns>
    /// <exception cref="InvalidOperationException">An entity contains a property that is absent from <paramref name="schema"/>.</exception>
    public static async Task ExportCSVAsync(this TableClient tableClient, TextWriter writer, CsvExportSchema schema)
    {
        await ExportCSVAsync(tableClient, writer, schema, CsvExportOptions.Default, NullLogger).ConfigureAwait(false);
    }

    /// <summary>
    /// Returns all rows in the table as CSV to the provided writer using the supplied schema and logging support.
    /// </summary>
    /// <param name="tableClient">The authenticated TableClient.</param>
    /// <param name="writer">TextWriter instance that takes the serialized result.</param>
    /// <param name="schema">The non-system properties to include in the CSV export.</param>
    /// <param name="logger">Optional logger.</param>
    /// <returns>A task representing the asynchronous export operation.</returns>
    /// <exception cref="InvalidOperationException">An entity contains a property that is absent from <paramref name="schema"/>.</exception>
    public static async Task ExportCSVAsync(this TableClient tableClient, TextWriter writer, CsvExportSchema schema, ILogger? logger)
    {
        await ExportCSVAsync(tableClient, writer, schema, CsvExportOptions.Default, logger).ConfigureAwait(false);
    }

    /// <summary>
    /// Returns all rows in the table as CSV to the provided writer using the supplied schema and export options.
    /// </summary>
    /// <param name="tableClient">The authenticated TableClient.</param>
    /// <param name="writer">TextWriter instance that takes the serialized result.</param>
    /// <param name="schema">The non-system properties to include in the CSV export.</param>
    /// <param name="options">Options controlling CSV formatting and included columns.</param>
    /// <param name="logger">Optional logger.</param>
    /// <returns>A task representing the asynchronous export operation.</returns>
    /// <exception cref="InvalidOperationException">An entity contains a property that is absent from <paramref name="schema"/>.</exception>
    [OverloadResolutionPriority(-1)]
    public static async Task ExportCSVAsync(this TableClient tableClient, TextWriter writer, CsvExportSchema schema, CsvExportOptions options, ILogger? logger = null)
    {
        logger ??= NullLogger;
        ArgumentNullException.ThrowIfNull(schema);
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();

        Stopwatch stopwatch = Stopwatch.StartNew();
        logger.LogInformation(LogEvents.CsvExportStarted, "Starting CSV export for table {TableName}. Schema properties: {PropertyCount}.", tableClient.Name, schema.Properties.Count);

        List<string> keys = CreateCSVKeys(schema, options);
        HashSet<string> schemaProperties = schema.Properties.ToHashSet(StringComparer.Ordinal);
        Dictionary<string, string>? lastWrittenPropertyTypes = options.TypeAnnotations == CsvTypeAnnotations.First
            ? new Dictionary<string, string>(StringComparer.Ordinal)
            : null;
        int rowsWritten = 0;

        using CsvWriter csv = CreateCSVWriter(writer, options);
        WriteCSVHeader(csv, keys);

        await foreach (TableEntity row in tableClient.QueryAsync<TableEntity>())
        {
            WriteCSVRow(csv, keys, schemaProperties, row, options, lastWrittenPropertyTypes);
            rowsWritten++;
        }

        csv.Flush();
        stopwatch.Stop();
        logger.LogInformation(LogEvents.CsvExportCompleted, "Completed CSV export for table {TableName}. Rows exported: {RowCount}, schema properties: {PropertyCount}, durationMs: {DurationMs}.", tableClient.Name, rowsWritten, schema.Properties.Count, stopwatch.ElapsedMilliseconds);
    }

    private static CsvExportSchema CreateCSVExportSchema(IEnumerable<TableEntity> rows)
    {
        HashSet<string> knownProperties = new(StringComparer.Ordinal);
        List<string> properties = [];

        foreach (TableEntity row in rows)
        {
            AddProperties(row, knownProperties, properties);
        }

        return new CsvExportSchema(properties);
    }

    private static void AddProperties(TableEntity row, HashSet<string> knownProperties, List<string> properties)
    {
        foreach (KeyValuePair<string, object> property in row)
        {
            if (IsExportedProperty(property.Key) && knownProperties.Add(property.Key))
            {
                properties.Add(property.Key);
            }
        }
    }

    private static void WriteCSV(TextWriter writer, CsvExportSchema schema, IEnumerable<TableEntity> rows, CsvExportOptions options)
    {
        List<string> keys = CreateCSVKeys(schema, options);
        HashSet<string> schemaProperties = schema.Properties.ToHashSet(StringComparer.Ordinal);
        Dictionary<string, string>? lastWrittenPropertyTypes = options.TypeAnnotations == CsvTypeAnnotations.First
            ? new Dictionary<string, string>(StringComparer.Ordinal)
            : null;

        using CsvWriter csv = CreateCSVWriter(writer, options);
        WriteCSVHeader(csv, keys);

        foreach (TableEntity row in rows)
        {
            WriteCSVRow(csv, keys, schemaProperties, row, options, lastWrittenPropertyTypes);
        }

        csv.Flush();
    }

    private static List<string> CreateCSVKeys(CsvExportSchema schema, CsvExportOptions options)
    {
        List<string> keys = [];
        if (options.IncludePartitionKeys)
        {
            keys.Add("PartitionKey");
        }

        if (options.IncludeRowKeys)
        {
            keys.Add("RowKey");
        }

        if (options.IncludeTimestamps)
        {
            keys.Add("Timestamp");
        }

        foreach (string property in schema.Properties)
        {
            keys.Add(property);
            if (options.TypeAnnotations != CsvTypeAnnotations.None)
            {
                keys.Add(property + TYPE_SUFFIX);
            }
        }

        return keys;
    }

    private static CsvWriter CreateCSVWriter(TextWriter writer, CsvExportOptions options)
    {
        CsvConfiguration configuration = new(CultureInfo.InvariantCulture)
        {
            Delimiter = options.Delimiter
        };

        CsvWriter csv = new(writer, configuration);

        // preserve milliseconds, truncate trailing zeros
        csv.Context.TypeConverterOptionsCache.GetOptions<DateTime>().Formats = ["yyyy-MM-ddTHH:mm:ss.FFFFFFFZ"];
        csv.Context.TypeConverterCache.AddConverter<DateTimeOffset>(new UtcDateTimeOffsetConverter());

        // serialize byte arrays as base64 strings
        csv.Context.TypeConverterCache.AddConverter<byte[]>(new BinaryConverter());

        // serialize booleans lowercase
        csv.Context.TypeConverterCache.AddConverter<bool>(new BoolConverter());

        return csv;
    }

    private static void WriteCSVHeader(CsvWriter csv, IEnumerable<string> keys)
    {
        foreach (string key in keys)
        {
            csv.WriteField(key);
        }
        csv.NextRecord();
    }

    private static void WriteCSVRow(
        CsvWriter csv,
        IEnumerable<string> keys,
        HashSet<string> schemaProperties,
        TableEntity row,
        CsvExportOptions options,
        Dictionary<string, string>? lastWrittenPropertyTypes)
    {
        foreach (KeyValuePair<string, object> property in row)
        {
            if (IsExportedProperty(property.Key) && !schemaProperties.Contains(property.Key))
            {
                throw new InvalidOperationException($"The property '{property.Key}' is not included in the CSV export schema.");
            }
        }

        foreach (string key in keys)
        {
            if (row.TryGetValue(key, out object? value))
            {
                // write the value of the property
                csv.WriteField(value);
            }
            else if (key.EndsWith(TYPE_SUFFIX, StringComparison.Ordinal))
            {
                // write the type of the property according to the configured annotation mode
                string propertyName = key[..^TYPE_SUFFIX.Length];
                if (row.TryGetValue(propertyName, out object? typedValue) && typedValue is not null)
                {
                    string typeName = typedValue.GetPropertyTypeName();
                    bool writeType;

                    if (options.TypeAnnotations == CsvTypeAnnotations.All)
                    {
                        writeType = true;
                    }
                    else if (options.TypeAnnotations == CsvTypeAnnotations.First)
                    {
                        bool isEmptyStringOrBinary = typedValue is string { Length: 0 } or byte[] { Length: 0 };
                        bool isFirstOrChanged = !lastWrittenPropertyTypes!.TryGetValue(propertyName, out string? previousType)
                            || !string.Equals(previousType, typeName, StringComparison.Ordinal);

                        writeType = isFirstOrChanged || isEmptyStringOrBinary;
                        if (isFirstOrChanged)
                        {
                            lastWrittenPropertyTypes[propertyName] = typeName;
                        }
                    }
                    else
                    {
                        writeType = false;
                    }

                    csv.WriteField(writeType ? typeName : "");
                }
                else
                {
                    csv.WriteField("");
                }
            }
            else
            {
                // write an empty field
                csv.WriteField("");
            }
        }
        csv.NextRecord();
    }

    private static bool IsExportedProperty(string propertyName)
    {
        return propertyName != "odata.etag" && !SYSTEM_PROPERTIES.Contains(propertyName);
    }

    private static void EnsureSeparateMetadataTable(TableClient tableClient, TableClient metadataTableClient)
    {
        ArgumentNullException.ThrowIfNull(metadataTableClient);
        if (tableClient.Uri == metadataTableClient.Uri)
        {
            throw new InvalidOperationException("The metadata table must be separate from the source table.");
        }
    }

    private static string GetSchemaPartitionKey(TableClient tableClient)
    {
        byte[] hash = SHA256.HashData(Encoding.UTF8.GetBytes(tableClient.Uri.AbsoluteUri));
        return Convert.ToHexString(hash);
    }


    /// <summary>
    /// Imports a CSV read stream to Table Storage.
    /// </summary>
    /// <param name="tableClient">The authenticated TableClient.</param>
    /// <param name="reader">TextReader instance providing access to the CSV.</param>
    /// <returns>A task representing the asynchronous import operation.</returns>
    public static async Task ImportCSVAsync(this TableClient tableClient, TextReader reader)
    {
        await ImportCSVAsync(tableClient, reader, CsvImportOptions.Default, NullLogger).ConfigureAwait(false);
    }

    /// <summary>
    /// Imports a CSV read stream to Table Storage with logging support.
    /// </summary>
    /// <param name="tableClient">The authenticated TableClient.</param>
    /// <param name="reader">TextReader instance providing access to the CSV.</param>
    /// <param name="logger">Optional logger.</param>
    /// <returns>A task representing the asynchronous import operation.</returns>
    public static async Task ImportCSVAsync(this TableClient tableClient, TextReader reader, ILogger? logger)
    {
        await ImportCSVAsync(tableClient, reader, CsvImportOptions.Default, logger).ConfigureAwait(false);
    }

    /// <summary>
    /// Imports a CSV read stream to Table Storage using the specified import options.
    /// </summary>
    /// <param name="tableClient">The authenticated TableClient.</param>
    /// <param name="reader">TextReader instance providing access to the CSV.</param>
    /// <param name="options">Options controlling CSV parsing, type inference, and table write behavior.</param>
    /// <param name="logger">Optional logger.</param>
    /// <returns>A task representing the asynchronous import operation.</returns>
    [OverloadResolutionPriority(-1)]
    public static async Task ImportCSVAsync(this TableClient tableClient, TextReader reader, CsvImportOptions options, ILogger? logger = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        logger ??= NullLogger;

        Stopwatch stopwatch = Stopwatch.StartNew();
        logger.LogInformation(LogEvents.CsvImportStarted, "Starting CSV import for table {TableName}.", tableClient.Name);

        CsvConfiguration configuration = new(CultureInfo.InvariantCulture)
        {
            Delimiter = options.Delimiter,
            TrimOptions = options.TrimFields ? TrimOptions.Trim : TrimOptions.None
        };

        using CsvReader csv = new(reader, configuration);
        if (!csv.Read())
        {
            stopwatch.Stop();
            logger.LogInformation(LogEvents.CsvImportCompleted, "Completed CSV import for table {TableName}. Rows imported: {ImportedCount}, durationMs: {DurationMs}.", tableClient.Name, 0, stopwatch.ElapsedMilliseconds);
            return;
        }

        csv.ReadHeader();
        List<TableEntity> entities = [];
        int rowIndex = 1;
        int importedCount = 0;

        Dictionary<string, int> typeColumnIndices = new(StringComparer.Ordinal);
        Dictionary<string, string> rememberedColumnTypes = new(StringComparer.Ordinal);

        // Validate once, covering every column including PartitionKey/RowKey/Timestamp and @type/@odata.type
        // columns — the per-row duplicate check further down only covers non-system properties,
        // since system properties are set via direct property assignment rather than entity.Add.
        if (csv.HeaderRecord is not null)
        {
            HashSet<string> seenHeaders = new(StringComparer.Ordinal);
            for (int headerIndex = 0; headerIndex < csv.HeaderRecord.Length; headerIndex++)
            {
                string header = csv.HeaderRecord[headerIndex];
                if (string.IsNullOrEmpty(header))
                {
                    continue;
                }

                if (!seenHeaders.Add(header))
                {
                    ArgumentException ex = new($"An item with the same key has already been added. Key: {header}", nameof(header));
                    logger.LogWarning(LogEvents.CsvImportInvalidColumn, ex, "CSV import failed for table {TableName}: invalid column {ColumnName} at row {RowIndex}.", tableClient.Name, header, rowIndex);
                    throw new InvalidDataException($"CSV import failed at row {rowIndex}, column '{header}'.", ex);
                }

                if (TryGetAnnotatedPropertyName(header, out string propertyName) && !typeColumnIndices.TryAdd(propertyName, headerIndex))
                {
                    ArgumentException ex = new($"Multiple type annotation columns were declared for property '{propertyName}'.", nameof(header));
                    logger.LogWarning(LogEvents.CsvImportInvalidColumn, ex, "CSV import failed for table {TableName}: invalid column {ColumnName} at row {RowIndex}.", tableClient.Name, header, rowIndex);
                    throw new InvalidDataException($"CSV import failed at row {rowIndex}, column '{header}'.", ex);
                }
            }
        }

        while (csv.Read())
        {
            rowIndex++;
            // loop through fields while index is not out of bounds
            TableEntity entity = [];
            bool hasAnyNonEmptyField = false;
            int i = 0;
            while (csv.TryGetField(i, out string? field))
            {
                if (csv.HeaderRecord is null || i >= csv.HeaderRecord.Length || string.IsNullOrEmpty(csv.HeaderRecord[i]))
                {
                    logger.LogWarning(LogEvents.CsvImportMissingHeader, "CSV import failed for table {TableName}: missing header at row {RowIndex}, column index {ColumnIndex}.", tableClient.Name, rowIndex, i);
                    throw new InvalidDataException($"CSV import failed because the header for column index {i} is missing at row {rowIndex}.");
                }
                string label = csv.HeaderRecord[i];
                if (!string.IsNullOrEmpty(field))
                {
                    hasAnyNonEmptyField = true;
                }

                if (SYSTEM_PROPERTIES.Contains(label))
                {
                    switch (label)
                    {
                        case "PartitionKey":
                            entity.PartitionKey = field ?? string.Empty;
                            break;
                        case "RowKey":
                            entity.RowKey = field ?? string.Empty;
                            break;
                        case "Timestamp":
                            if (options.IgnoreTimestamps || string.IsNullOrEmpty(field))
                            {
                                break;
                            }

                            try
                            {
                                entity.Timestamp = DateTimeOffset.Parse(field, CultureInfo.InvariantCulture);
                            }
                            catch (FormatException ex)
                            {
                                logger.LogWarning(LogEvents.CsvImportInvalidTimestamp, ex, "CSV import failed for table {TableName}: invalid Timestamp value at row {RowIndex}.", tableClient.Name, rowIndex);
                                throw new InvalidDataException($"CSV import failed at row {rowIndex}, column 'Timestamp'.", ex);
                            }
                            break;
                    }
                }
                else if (!IsTypeAnnotationColumn(label))
                {
                    string? explicitType = null;
                    if (typeColumnIndices.TryGetValue(label, out int typeColumnIndex) &&
                        csv.TryGetField(typeColumnIndex, out string? rawType))
                    {
                        explicitType = NormalizeDeclaredType(rawType);
                    }

                    if (explicitType is not null)
                    {
                        rememberedColumnTypes[label] = explicitType;
                    }

                    bool hasValue = !string.IsNullOrEmpty(field);
                    if (hasValue || explicitType is "String" or "Binary")
                    {
                        object value;
                        if (explicitType is not null)
                        {
                            try
                            {
                                value = CoerceType(explicitType, field ?? string.Empty);
                            }
                            catch (Exception ex) when (ex is FormatException or InvalidOperationException or OverflowException)
                            {
                                logger.LogWarning(LogEvents.CsvImportTypeCoercionFailed, ex, "CSV import failed for table {TableName}: type coercion error at row {RowIndex}, column {ColumnName}, declared type {DeclaredType}.", tableClient.Name, rowIndex, label, explicitType);
                                throw new InvalidDataException($"CSV import failed at row {rowIndex}, column '{label}', declared type '{explicitType}'.", ex);
                            }
                        }
                        else if (rememberedColumnTypes.TryGetValue(label, out string? carriedType))
                        {
                            try
                            {
                                value = CoerceType(carriedType, field!);
                            }
                            catch (Exception ex) when (ex is FormatException or InvalidOperationException or OverflowException)
                            {
                                // A carried-forward type from an earlier row may not match mixed-type cells in later rows.
                                string fallbackType = options.InferTypes ? InferEdmType(field!) : "String";
                                value = CoerceType(fallbackType, field!);
                            }
                        }
                        else
                        {
                            string inferredType = options.InferTypes ? InferEdmType(field!) : "String";
                            value = CoerceType(inferredType, field!);
                        }

                        try
                        {
                            // TableEntity.Add does not throw on a duplicate key (unlike Dictionary<TKey,TValue>.Add) —
                            // it silently overwrites, so a duplicate CSV column header would otherwise pass silently.
                            // Unreachable in practice once the header-level duplicate check above has run, but kept
                            // as a single-lookup (TryAdd, not ContainsKey+Add) safety net.
                            if (!entity.TryAdd(label, value))
                            {
                                throw new ArgumentException($"An item with the same key has already been added. Key: {label}", nameof(label));
                            }
                        }
                        catch (ArgumentException ex)
                        {
                            logger.LogWarning(LogEvents.CsvImportInvalidColumn, ex, "CSV import failed for table {TableName}: invalid column {ColumnName} at row {RowIndex}.", tableClient.Name, label, rowIndex);
                            throw new InvalidDataException($"CSV import failed at row {rowIndex}, column '{label}'.", ex);
                        }
                    }
                }

                i++;
            }

            if (!hasAnyNonEmptyField)
            {
                continue;
            }

            entities.Add(entity);

            if (entities.Count == MAX_BATCH_SIZE)
            {
                logger.LogDebug(LogEvents.CsvImportBatchSubmitting, "Submitting CSV import batch for table {TableName}. Batch entity count: {BatchEntityCount}.", tableClient.Name, entities.Count);
                await SubmitImportBatchAsync(tableClient, entities, options.TransactionActionType).ConfigureAwait(false);
                logger.LogDebug(LogEvents.CsvImportBatchSubmitted, "Submitted CSV import batch for table {TableName}. Batch entity count: {BatchEntityCount}.", tableClient.Name, entities.Count);
                importedCount += entities.Count;
                entities = [];
            }
        }
        if (entities.Count > 0)
        {
            logger.LogDebug(LogEvents.CsvImportBatchSubmitting, "Submitting final CSV import batch for table {TableName}. Batch entity count: {BatchEntityCount}.", tableClient.Name, entities.Count);
            await SubmitImportBatchAsync(tableClient, entities, options.TransactionActionType).ConfigureAwait(false);
            logger.LogDebug(LogEvents.CsvImportBatchSubmitted, "Submitted final CSV import batch for table {TableName}. Batch entity count: {BatchEntityCount}.", tableClient.Name, entities.Count);
            importedCount += entities.Count;
        }
        stopwatch.Stop();
        logger.LogInformation(LogEvents.CsvImportCompleted, "Completed CSV import for table {TableName}. Rows imported: {ImportedCount}, durationMs: {DurationMs}.", tableClient.Name, importedCount, stopwatch.ElapsedMilliseconds);
    }

    private static async Task SubmitImportBatchAsync(
        TableClient tableClient,
        List<TableEntity> entities,
        TableTransactionActionType transactionActionType)
    {
        bool isAdd = transactionActionType == TableTransactionActionType.Add;
        bool requiresETag = transactionActionType is TableTransactionActionType.UpdateMerge
            or TableTransactionActionType.UpdateReplace;

        if (isAdd)
        {
            HashSet<(string? PartitionKey, string? RowKey)> batchKeys = [];
            foreach (TableEntity entity in entities)
            {
                if (!batchKeys.Add((entity.PartitionKey, entity.RowKey)))
                {
                    throw new InvalidDataException(
                        $"CSV import failed because duplicate PartitionKey '{entity.PartitionKey}' and RowKey '{entity.RowKey}' appeared in the same Add batch.");
                }
            }
        }

        foreach (IGrouping<string, TableEntity> partition in entities.GroupBy(entity => entity.PartitionKey))
        {
            List<TableTransactionAction> actions = [];
            HashSet<string> seenRowKeys = new(StringComparer.Ordinal);

            foreach (TableEntity entity in partition)
            {
                bool isDuplicateRowKey = !isAdd && !seenRowKeys.Add(entity.RowKey);
                if (actions.Count == MAX_BATCH_SIZE || isDuplicateRowKey)
                {
                    await tableClient.SubmitTransactionAsync(actions).ConfigureAwait(false);
                    actions = [];
                    seenRowKeys.Clear();
                    if (!isAdd)
                    {
                        seenRowKeys.Add(entity.RowKey);
                    }
                }

                TableTransactionAction action = requiresETag
                    ? new TableTransactionAction(transactionActionType, entity, global::Azure.ETag.All)
                    : new TableTransactionAction(transactionActionType, entity);
                actions.Add(action);
            }

            if (actions.Count > 0)
            {
                await tableClient.SubmitTransactionAsync(actions).ConfigureAwait(false);
            }
        }
    }

    private static bool IsTypeAnnotationColumn(string header)
    {
        return TryGetAnnotatedPropertyName(header, out _);
    }

    private static bool TryGetAnnotatedPropertyName(string header, out string propertyName)
    {
        if (header.EndsWith(ODATA_TYPE_SUFFIX, StringComparison.Ordinal) && header.Length > ODATA_TYPE_SUFFIX.Length)
        {
            propertyName = header[..^ODATA_TYPE_SUFFIX.Length];
            return true;
        }

        if (header.EndsWith(TYPE_SUFFIX, StringComparison.Ordinal) && header.Length > TYPE_SUFFIX.Length)
        {
            propertyName = header[..^TYPE_SUFFIX.Length];
            return true;
        }

        propertyName = string.Empty;
        return false;
    }

    private static string? NormalizeDeclaredType(string? rawType)
    {
        if (string.IsNullOrWhiteSpace(rawType))
        {
            return null;
        }

        string trimmed = rawType.Trim();
        if (trimmed.StartsWith(EDM_PREFIX, StringComparison.OrdinalIgnoreCase))
        {
            trimmed = trimmed[EDM_PREFIX.Length..];
        }

        return trimmed.Length == 0 ? null : trimmed;
    }

    private static string InferEdmType(string value)
    {
        string trimmed = value.Trim();
        if (trimmed.Length == 0)
        {
            return "String";
        }

        if (trimmed.Equals("true", StringComparison.OrdinalIgnoreCase) ||
            trimmed.Equals("false", StringComparison.OrdinalIgnoreCase))
        {
            return "Boolean";
        }

        if (GuidPattern().IsMatch(trimmed) && Guid.TryParse(trimmed, out _))
        {
            return "Guid";
        }

        if (DateTimePattern().IsMatch(trimmed) &&
            DateTimeOffset.TryParse(trimmed, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out DateTimeOffset dateTimeOffset) &&
            dateTimeOffset.UtcDateTime >= MinAzureTableDateTimeUtc)
        {
            return "DateTime";
        }

        if (IntegerPattern().IsMatch(trimmed))
        {
            if (int.TryParse(trimmed, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out int intValue))
            {
                return string.Equals(intValue.ToString(CultureInfo.InvariantCulture), trimmed, StringComparison.Ordinal)
                    ? "Int32"
                    : "String";
            }

            if (long.TryParse(trimmed, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long longValue))
            {
                return string.Equals(longValue.ToString(CultureInfo.InvariantCulture), trimmed, StringComparison.Ordinal)
                    ? "Int64"
                    : "String";
            }

            // Do not fall through to Double for digit-only values exceeding Int64 range, which would lose precision.
            return "String";
        }

        if ((trimmed.Equals("NaN", StringComparison.Ordinal) || DoublePattern().IsMatch(trimmed)) &&
            double.TryParse(trimmed, NumberStyles.Float, CultureInfo.InvariantCulture, out double doubleValue) &&
            (double.IsNaN(doubleValue) || double.IsFinite(doubleValue)))
        {
            return "Double";
        }

        return "String";
    }

    private static object CoerceType(string? type, string field)
    {
        return type switch
        {
            "Boolean" => bool.Parse(field),
            "DateTime" => DateTimeOffset.Parse(field, CultureInfo.InvariantCulture),
            "Double" => double.Parse(field, CultureInfo.InvariantCulture),
            "Guid" => Guid.Parse(field),
            "Int32" or "int" => int.Parse(field, CultureInfo.InvariantCulture),
            "Int64" or "long" => long.Parse(field, CultureInfo.InvariantCulture),
            "Binary" => Convert.FromBase64String(field),
            _ => field,
        };
    }
}
