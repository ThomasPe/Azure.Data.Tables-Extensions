using Azure.Data.Tables;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace Medienstudio.Azure.Data.Tables.JSON;

/// <summary>
/// Provides extension methods for exporting and importing Azure Table Storage data as newline-delimited JSON (NDJSON).
/// </summary>
public static class Extensions
{
    const string TYPE_SUFFIX = "@type";
    const string ODATA_TYPE_SUFFIX = "@odata.type";
    const string EDM_PREFIX = "Edm.";
    const string DATETIME_FORMAT = "yyyy-MM-ddTHH:mm:ss.FFFFFFFZ";
    const int MAX_BATCH_COUNT = 100;
    // Table Storage rejects transactions with a body over 4 MiB. Stay a little below, since row sizes are estimated.
    const int MAX_BATCH_BYTES = (4 * 1024 * 1024) - (64 * 1024);
    // Upper bound for the multipart headers and request line that the SDK adds for every row of a transaction.
    const int ROW_OVERHEAD_BYTES = 1024;
    static readonly string[] SYSTEM_PROPERTIES = ["PartitionKey", "RowKey", "Timestamp"];

    /// <summary>
    /// Returns all rows in the table as newline-delimited JSON to the provided writer.
    /// </summary>
    /// <param name="tableClient">The authenticated TableClient</param>
    /// <param name="writer">TextWriter instance that takes the serialized result</param>
    /// <returns>Task<void></void></returns>
    public static async Task ExportJSONAsync(this TableClient tableClient, TextWriter writer)
    {
        await foreach (TableEntity row in tableClient.QueryAsync<TableEntity>())
        {
            await WriteJSONLineAsync(writer, row);
        }

        await writer.FlushAsync();
    }

    /// <summary>
    /// Returns all rows in the table as newline-delimited JSON to the provided writer after buffering them in memory.
    /// </summary>
    /// <param name="tableClient">The authenticated TableClient</param>
    /// <param name="writer">TextWriter instance that takes the serialized result</param>
    /// <returns>Task<void></void></returns>
    /// <remarks>Use this method only when the table fits comfortably in memory. It queries the table once and buffers every entity before writing.</remarks>
    public static async Task ExportJSONInMemoryAsync(this TableClient tableClient, TextWriter writer)
    {
        List<TableEntity> rows = [];
        await foreach (TableEntity row in tableClient.QueryAsync<TableEntity>())
        {
            rows.Add(row);
        }

        foreach (TableEntity row in rows)
        {
            await WriteJSONLineAsync(writer, row);
        }

        await writer.FlushAsync();
    }

    private static async Task WriteJSONLineAsync(TextWriter writer, TableEntity row)
    {
        JsonObject json = [];
        json["PartitionKey"] = row.PartitionKey;
        json["RowKey"] = row.RowKey;
        json["Timestamp"] = row.Timestamp?.UtcDateTime.ToString(DATETIME_FORMAT, CultureInfo.InvariantCulture);

        foreach (KeyValuePair<string, object> property in row)
        {
            if (!IsExportedProperty(property.Key))
            {
                continue;
            }

            json[property.Key] = ToJsonValue(property.Value);
            json[property.Key + TYPE_SUFFIX] = property.Value.GetPropertyTypeName();
        }

        // write an explicit LF regardless of TextWriter.NewLine so output bytes are stable across platforms
        await writer.WriteAsync(json.ToJsonString());
        await writer.WriteAsync('\n');
    }

    private static JsonValue? ToJsonValue(object? value)
    {
        if (value is null)
        {
            return null;
        }

        return value switch
        {
            byte[] bytes => JsonValue.Create(Convert.ToBase64String(bytes)),
            bool boolean => JsonValue.Create(boolean),
            DateTime dateTime => JsonValue.Create(dateTime.ToUniversalTime().ToString(DATETIME_FORMAT, CultureInfo.InvariantCulture)),
            DateTimeOffset dateTimeOffset => JsonValue.Create(dateTimeOffset.UtcDateTime.ToString(DATETIME_FORMAT, CultureInfo.InvariantCulture)),
            // JSON has no NaN or Infinity, so write them as the strings the table service uses
            double number when !double.IsFinite(number) => JsonValue.Create(number.ToString(CultureInfo.InvariantCulture)),
            double number => JsonValue.Create(number),
            Guid guid => JsonValue.Create(guid.ToString()),
            int int32 => JsonValue.Create(int32),
            long int64 => JsonValue.Create(int64),
            string text => JsonValue.Create(text),
            _ => JsonValue.Create(value.ToString()),
        };
    }

    private static bool IsExportedProperty(string propertyName)
    {
        return propertyName != "odata.etag" && !SYSTEM_PROPERTIES.Contains(propertyName);
    }

    /// <summary>
    /// Imports a newline-delimited JSON read stream to Table Storage. Fails if a row already exists.
    /// </summary>
    /// <param name="tableClient">The authenticated TableClient</param>
    /// <param name="reader">TextReader instance providing access to the NDJSON</param>
    /// <returns>A task representing the asynchronous import operation.</returns>
    public static async Task ImportJSONAsync(this TableClient tableClient, TextReader reader)
    {
        await ImportJSONAsync(tableClient, reader, TableTransactionActionType.Add);
    }

    /// <summary>
    /// Imports a newline-delimited JSON read stream to Table Storage using the specified action for every row.
    /// </summary>
    /// <param name="tableClient">The authenticated TableClient</param>
    /// <param name="reader">TextReader instance providing access to the NDJSON</param>
    /// <param name="actionType">The action used to write the rows. Use <see cref="TableTransactionActionType.UpsertReplace"/> or <see cref="TableTransactionActionType.UpsertMerge"/> to import into a table that already contains some of the rows, for example to repeat an interrupted import.</param>
    /// <returns>A task representing the asynchronous import operation.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="actionType"/> does not write rows.</exception>
    /// <exception cref="InvalidDataException">A property has an unsupported type or value.</exception>
    public static async Task ImportJSONAsync(this TableClient tableClient, TextReader reader, TableTransactionActionType actionType)
    {
        if (actionType is not (TableTransactionActionType.Add
            or TableTransactionActionType.UpsertMerge
            or TableTransactionActionType.UpsertReplace
            or TableTransactionActionType.UpdateMerge
            or TableTransactionActionType.UpdateReplace))
        {
            throw new ArgumentOutOfRangeException(nameof(actionType), actionType, "The specified transaction action type is not supported for JSON import.");
        }

        List<ImportRow> rows = [];

        string? line;
        while ((line = await reader.ReadLineAsync()) is not null)
        {
            if (string.IsNullOrWhiteSpace(line))
            {
                continue;
            }

            rows.Add(ParseJSONLine(line));

            if (rows.Count == MAX_BATCH_COUNT)
            {
                await SubmitRowsAsync(tableClient, rows, actionType);
                rows = [];
            }
        }

        if (rows.Count > 0)
        {
            await SubmitRowsAsync(tableClient, rows, actionType);
        }
    }

    private static async Task SubmitRowsAsync(TableClient tableClient, List<ImportRow> rows, TableTransactionActionType actionType)
    {
        bool isAdd = actionType == TableTransactionActionType.Add;
        bool requiresETag = actionType is TableTransactionActionType.UpdateMerge or TableTransactionActionType.UpdateReplace;

        foreach (IGrouping<string, ImportRow> partition in rows.GroupBy(row => row.Entity.PartitionKey, StringComparer.Ordinal))
        {
            List<TableTransactionAction> actions = [];
            HashSet<string> rowKeys = new(StringComparer.Ordinal);
            long batchBytes = 0;

            foreach (ImportRow row in partition)
            {
                // A transaction may contain each row only once. When overwriting, write a repeated row in a new
                // transaction so the last one wins. When adding, leave it to the service to reject the duplicate.
                bool isRepeatedRow = !isAdd && rowKeys.Contains(row.Entity.RowKey);
                if (actions.Count > 0 && (isRepeatedRow || batchBytes + row.EstimatedBytes > MAX_BATCH_BYTES))
                {
                    await tableClient.SubmitTransactionAsync(actions);
                    actions = [];
                    rowKeys.Clear();
                    batchBytes = 0;
                }

                actions.Add(requiresETag
                    ? new TableTransactionAction(actionType, row.Entity, global::Azure.ETag.All)
                    : new TableTransactionAction(actionType, row.Entity));
                rowKeys.Add(row.Entity.RowKey);
                batchBytes += row.EstimatedBytes;
            }

            await tableClient.SubmitTransactionAsync(actions);
        }
    }

    private static ImportRow ParseJSONLine(string line)
    {
        JsonObject json = JsonNode.Parse(line)?.AsObject() ?? throw new InvalidOperationException("Expected a JSON object per line.");
        TableEntity entity = [];

        foreach (KeyValuePair<string, JsonNode?> property in json)
        {
            if (property.Key.EndsWith(TYPE_SUFFIX, StringComparison.Ordinal))
            {
                continue;
            }

            if (SYSTEM_PROPERTIES.Contains(property.Key))
            {
                ApplySystemProperty(entity, property.Key, property.Value);
                continue;
            }

            string? type = json[property.Key + TYPE_SUFFIX]?.GetValue<string>();
            object? value = CoerceType(property.Key, type, property.Value);
            if (value is double number && !double.IsFinite(number))
            {
                // The SDK can't serialize these as numbers, but the service accepts them as annotated strings
                entity.Add(property.Key, number.ToString(CultureInfo.InvariantCulture));
                entity.Add(property.Key + ODATA_TYPE_SUFFIX, EDM_PREFIX + "Double");
            }
            else if (value is not null)
            {
                entity.Add(property.Key, value);
            }
        }

        return new ImportRow(entity, EstimateBytes(json, entity));
    }

    private static long EstimateBytes(JsonObject json, TableEntity entity)
    {
        // ToJsonString escapes non-ASCII characters just like the SDK does, so its length is the size in bytes.
        // The keys are counted again because some actions also put them in the request URL.
        return ROW_OVERHEAD_BYTES
            + json.ToJsonString().Length
            + (json.Count * (ODATA_TYPE_SUFFIX.Length + "\"\":\"Edm.DateTime\",".Length))
            + Uri.EscapeDataString(entity.PartitionKey ?? string.Empty).Length
            + Uri.EscapeDataString(entity.RowKey ?? string.Empty).Length;
    }

    private static void ApplySystemProperty(TableEntity entity, string key, JsonNode? node)
    {
        string? value = node?.GetValue<string>();
        if (value is null)
        {
            return;
        }

        switch (key)
        {
            // an empty string is a valid PartitionKey and RowKey
            case "PartitionKey":
                entity.PartitionKey = value;
                break;
            case "RowKey":
                entity.RowKey = value;
                break;
            case "Timestamp" when value.Length > 0:
                entity.Timestamp = ParseDateTime(value);
                break;
        }
    }

    private static object? CoerceType(string name, string? type, JsonNode? node)
    {
        if (node is null || node.GetValueKind() == JsonValueKind.Null)
        {
            return null;
        }

        return NormalizeType(type) switch
        {
            null => InferValue(name, node),
            "Boolean" => node.GetValue<bool>(),
            "DateTime" => ParseDateTime(node.GetValue<string>()),
            "Double" => ParseDouble(name, node),
            "Guid" => Guid.Parse(node.GetValue<string>()),
            "Int32" or "int" => node.GetValue<int>(),
            "Int64" or "long" => node.GetValue<long>(),
            "Binary" => Convert.FromBase64String(node.GetValue<string>()),
            "String" => node.GetValue<string>(),
            _ => throw new InvalidDataException($"Property '{name}' has the unsupported type '{type}'."),
        };
    }

    private static string? NormalizeType(string? type)
    {
        if (string.IsNullOrWhiteSpace(type))
        {
            return null;
        }

        string trimmed = type.Trim();
        return trimmed.StartsWith(EDM_PREFIX, StringComparison.OrdinalIgnoreCase) ? trimmed[EDM_PREFIX.Length..] : trimmed;
    }

    /// <summary>
    /// Derives the property type from the JSON value when the line doesn't declare one.
    /// </summary>
    private static object InferValue(string name, JsonNode node)
    {
        switch (node.GetValueKind())
        {
            case JsonValueKind.True:
                return true;
            case JsonValueKind.False:
                return false;
            case JsonValueKind.String:
                return node.GetValue<string>();
            case JsonValueKind.Number:
                JsonValue number = node.AsValue();
                if (number.TryGetValue(out int int32))
                {
                    return int32;
                }
                if (number.TryGetValue(out long int64))
                {
                    return int64;
                }
                if (number.ToJsonString().AsSpan().IndexOfAny(".eE") < 0)
                {
                    // a Double would silently change the value
                    throw new InvalidDataException($"Property '{name}' is too large for Int64. Declare its type in '{name}{TYPE_SUFFIX}'.");
                }
                return ParseDouble(name, node);
            default:
                throw new InvalidDataException($"Property '{name}' contains a nested JSON object or array, which Table Storage doesn't support.");
        }
    }

    private static double ParseDouble(string name, JsonNode node)
    {
        if (node.GetValueKind() == JsonValueKind.String)
        {
            return node.GetValue<string>() switch
            {
                "NaN" => double.NaN,
                "Infinity" => double.PositiveInfinity,
                "-Infinity" => double.NegativeInfinity,
                _ => throw new InvalidDataException($"Property '{name}' is not a valid Double."),
            };
        }

        double value = node.GetValue<double>();
        return double.IsFinite(value) ? value : throw new InvalidDataException($"Property '{name}' is outside the range of a Double.");
    }

    private static DateTimeOffset ParseDateTime(string value)
    {
        // Treat values without an offset as UTC instead of the time zone of the machine running the import
        return DateTimeOffset.Parse(value, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal);
    }

    private readonly record struct ImportRow(TableEntity Entity, long EstimatedBytes);
}
