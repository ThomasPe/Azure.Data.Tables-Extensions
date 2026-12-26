using Azure.Data.Tables;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using Medienstudio.Azure.Data.Tables.Extensions;
using System.Globalization;
using System.Text;
using System.Text.Json.Nodes;

namespace Medienstudio.Azure.Data.Tables.JSON.Tests;

[TestClass]
public class ExtensionTests
{
    private const string ConnectionString = "UseDevelopmentStorage=true";

    private TableServiceClient _tableServiceClient = null!;
    private TableClient _tableClient = null!;

    private const string specialChars = "äöüßÄÖÜ#-.;:_!§$%&/()=?`´*'+~<>|@€{[]}\\^°²³";

    [TestInitialize]
    public void Initialize()
    {
        _tableServiceClient = new TableServiceClient(ConnectionString);
        _tableClient = _tableServiceClient.GetTableClient(RandomTableName());
        _tableClient.CreateIfNotExists();
    }

    [TestMethod]
    public async Task TestExportFile()
    {
        CreateTestData();
        using StreamWriter writer = File.CreateText("test.ndjson");
        await _tableClient.ExportJSONAsync(writer);
        Assert.IsTrue(File.Exists("test.ndjson"));

        string[] lines = File.ReadAllLines("test.ndjson");
        Assert.AreEqual(10, lines.Length);

        JsonObject binary = ParseLine(lines, "01-binary");
        Assert.AreEqual("partition", binary["PartitionKey"]!.GetValue<string>());
        Assert.AreEqual("YmluYXJ5", binary["binary"]!.GetValue<string>());
        Assert.AreEqual("Binary", binary["binary@type"]!.GetValue<string>());

        JsonObject boolRow = ParseLine(lines, "02-bool");
        Assert.IsTrue(boolRow["bool"]!.GetValue<bool>());
        Assert.AreEqual("Boolean", boolRow["bool@type"]!.GetValue<string>());

        JsonObject dateTime = ParseLine(lines, "03-datetime");
        Assert.AreEqual("2020-01-01T01:01:01Z", dateTime["datetime"]!.GetValue<string>());
        Assert.AreEqual("DateTime", dateTime["datetime@type"]!.GetValue<string>());

        JsonObject dateTimeOffset = ParseLine(lines, "04-datetimeoffset");
        Assert.AreEqual("2019-12-31T23:01:01Z", dateTimeOffset["datetimeoffset"]!.GetValue<string>());
        Assert.AreEqual("DateTime", dateTimeOffset["datetimeoffset@type"]!.GetValue<string>());

        JsonObject doubleRow = ParseLine(lines, "05-double");
        Assert.AreEqual("1.1", doubleRow["double"]!.ToJsonString());
        Assert.AreEqual("Double", doubleRow["double@type"]!.GetValue<string>());

        JsonObject guid = ParseLine(lines, "06-guid");
        Assert.IsTrue(Guid.TryParse(guid["guid"]!.GetValue<string>(), out _));
        Assert.AreEqual("Guid", guid["guid@type"]!.GetValue<string>());

        JsonObject intRow = ParseLine(lines, "07-int");
        Assert.AreEqual(1, intRow["int"]!.GetValue<int>());
        Assert.AreEqual("Int32", intRow["int@type"]!.GetValue<string>());

        JsonObject longRow = ParseLine(lines, "08-long");
        Assert.AreEqual(1L, longRow["long"]!.GetValue<long>());
        Assert.AreEqual("Int64", longRow["long@type"]!.GetValue<string>());

        JsonObject specialCharsRow = ParseLine(lines, "09-specialChars");
        Assert.AreEqual(specialChars, specialCharsRow["specialChars"]!.GetValue<string>());
        Assert.AreEqual("String", specialCharsRow["specialChars@type"]!.GetValue<string>());

        JsonObject quotesRow = ParseLine(lines, "10-quotes");
        Assert.AreEqual("string with \"quotes\"", quotesRow["quotes"]!.GetValue<string>());
        Assert.AreEqual("String", quotesRow["quotes@type"]!.GetValue<string>());
    }

    [TestMethod]
    public async Task TestExportAzureBlob()
    {
        CreateTestData();
        BlobContainerClient containerClient = new(ConnectionString, "testcontainer");
        containerClient.CreateIfNotExists();
        BlobClient blobClient = containerClient.GetBlobClient("test.ndjson");

        Stream stream = await blobClient.OpenWriteAsync(true, new BlobOpenWriteOptions() { HttpHeaders = new BlobHttpHeaders { ContentType = "application/x-ndjson" } });
        using StreamWriter writer = new(stream);

        await _tableClient.ExportJSONAsync(writer);
        Assert.IsTrue(await blobClient.ExistsAsync());
    }

    [TestMethod]
    public async Task TestExportInMemory()
    {
        CreateTestData();
        string defaultExport = await ExportToStringAsync(writer => _tableClient.ExportJSONAsync(writer));
        string inMemoryExport = await ExportToStringAsync(writer => _tableClient.ExportJSONInMemoryAsync(writer));

        Assert.AreEqual(defaultExport, inMemoryExport);

        string[] lines = inMemoryExport.Split('\n', StringSplitOptions.RemoveEmptyEntries);
        Assert.AreEqual(10, lines.Length);
    }

    [TestMethod]
    public async Task TestExportEmptyTable()
    {
        string defaultExport = await ExportToStringAsync(writer => _tableClient.ExportJSONAsync(writer));
        string inMemoryExport = await ExportToStringAsync(writer => _tableClient.ExportJSONInMemoryAsync(writer));

        Assert.AreEqual(string.Empty, defaultExport);
        Assert.AreEqual(defaultExport, inMemoryExport);
    }

    [TestMethod]
    public async Task TestExportExcludesODataEtag()
    {
        TableEntity entity = new("partition", "etag")
        {
            { "odata.etag", "ignored" },
            { "value", "included" }
        };
        _tableClient.AddEntity(entity);

        string export = await ExportToStringAsync(writer => _tableClient.ExportJSONAsync(writer));
        Assert.IsFalse(export.Contains("odata.etag", StringComparison.Ordinal));

        JsonObject row = JsonNode.Parse(export.Trim())!.AsObject();
        Assert.AreEqual("included", row["value"]!.GetValue<string>());
    }

    [TestMethod]
    public async Task TestImportFile()
    {
        TableClient sourceTableClient = _tableServiceClient.GetTableClient(RandomTableName());
        sourceTableClient.CreateIfNotExists();
        string sourceJson;
        try
        {
            CreateTestData(sourceTableClient);
            sourceJson = await ExportToStringAsync(writer => sourceTableClient.ExportJSONAsync(writer));
        }
        finally
        {
            sourceTableClient.Delete();
        }

        using StringReader reader = new(sourceJson);
        await _tableClient.ImportJSONAsync(reader);

        string outputJson = await ExportToStringAsync(writer => _tableClient.ExportJSONAsync(writer));

        string[] sourceLines = sourceJson.Split('\n', StringSplitOptions.RemoveEmptyEntries);
        string[] outputLines = outputJson.Split('\n', StringSplitOptions.RemoveEmptyEntries);
        Assert.AreEqual(sourceLines.Length, outputLines.Length);

        for (int i = 0; i < sourceLines.Length; i++)
        {
            JsonObject sourceRow = JsonNode.Parse(sourceLines[i])!.AsObject();
            JsonObject outputRow = JsonNode.Parse(outputLines[i])!.AsObject();

            foreach (KeyValuePair<string, JsonNode?> property in sourceRow)
            {
                if (property.Key == "Timestamp")
                {
                    continue;
                }

                Assert.AreEqual(property.Value?.ToJsonString(), outputRow[property.Key]?.ToJsonString(), $"Mismatch for property '{property.Key}'");
            }
        }
    }

    [TestMethod]
    public async Task TestImportBatch()
    {
        StringBuilder builder = new();
        for (int i = 0; i < 250; i++)
        {
            builder.AppendLine($$"""{"PartitionKey":"partition","RowKey":"row-{{i:0000}}","value":{{i}},"value@type":"Int32"}""");
        }

        using StringReader reader = new(builder.ToString());
        await _tableClient.ImportJSONAsync(reader);

        List<TableEntity> rows = await _tableClient.GetAllEntitiesAsync<TableEntity>();
        Assert.AreEqual(250, rows.Count);
    }

    [TestMethod]
    public async Task TestImportPreservesEmptyValues()
    {
        const string jsonLine = """{"PartitionKey":"partition","RowKey":"empty","emptyString":"","emptyString@type":"String","emptyBinary":"","emptyBinary@type":"Binary","emptyInt32":null,"emptyInt32@type":"Int32"}""";
        using StringReader reader = new(jsonLine);

        await _tableClient.ImportJSONAsync(reader);

        TableEntity entity = (await _tableClient.GetEntityAsync<TableEntity>("partition", "empty")).Value;
        Assert.AreEqual(string.Empty, entity.GetString("emptyString"));
        CollectionAssert.AreEqual(Array.Empty<byte>(), entity.GetBinary("emptyBinary"));
        Assert.IsFalse(entity.ContainsKey("emptyInt32"));
    }

    [TestMethod]
    public async Task TestNonFiniteDoublesRoundTrip()
    {
        // The SDK can't write these as numbers, other clients store them as annotated strings
        TableEntity entity = new("partition", "non-finite")
        {
            { "nan", "NaN" },
            { "nan@odata.type", "Edm.Double" },
            { "positive", "Infinity" },
            { "positive@odata.type", "Edm.Double" },
            { "negative", "-Infinity" },
            { "negative@odata.type", "Edm.Double" }
        };
        _tableClient.AddEntity(entity);

        string export = await ExportToStringAsync(writer => _tableClient.ExportJSONAsync(writer));
        JsonObject row = JsonNode.Parse(export)!.AsObject();
        Assert.AreEqual("NaN", row["nan"]!.GetValue<string>());
        Assert.AreEqual("Double", row["nan@type"]!.GetValue<string>());

        _tableClient.DeleteEntity("partition", "non-finite");
        await ImportAsync(export);

        TableEntity imported = (await _tableClient.GetEntityAsync<TableEntity>("partition", "non-finite")).Value;
        Assert.AreEqual(double.NaN, imported["nan"]);
        Assert.AreEqual(double.PositiveInfinity, imported["positive"]);
        Assert.AreEqual(double.NegativeInfinity, imported["negative"]);
    }

    [TestMethod]
    [DataRow("", "row")]
    [DataRow("partition", "")]
    [DataRow("", "")]
    public async Task TestEmptyKeysRoundTrip(string partitionKey, string rowKey)
    {
        _tableClient.AddEntity(new TableEntity(partitionKey, rowKey) { { "value", "kept" } });
        string export = await ExportToStringAsync(writer => _tableClient.ExportJSONAsync(writer));
        _tableClient.DeleteEntity(partitionKey, rowKey);

        await ImportAsync(export);

        TableEntity imported = (await _tableClient.GetEntityAsync<TableEntity>(partitionKey, rowKey)).Value;
        Assert.AreEqual("kept", imported.GetString("value"));
    }

    [TestMethod]
    public async Task TestImportInfersMissingTypes()
    {
        await ImportAsync("""{"PartitionKey":"partition","RowKey":"row","string":"5","true":true,"false":false,"int":5,"long":5000000000,"double":1.5,"wholeDouble":5.0,"exponent":5e2,"null":null}""");

        TableEntity entity = (await _tableClient.GetEntityAsync<TableEntity>("partition", "row")).Value;
        Assert.AreEqual("5", entity["string"]);
        Assert.AreEqual(true, entity["true"]);
        Assert.AreEqual(false, entity["false"]);
        Assert.AreEqual(5, entity["int"]);
        Assert.AreEqual(5000000000L, entity["long"]);
        Assert.AreEqual(1.5, entity["double"]);
        Assert.AreEqual(5.0, entity["wholeDouble"]);
        Assert.AreEqual(500.0, entity["exponent"]);
        Assert.IsFalse(entity.ContainsKey("null"));
    }

    [TestMethod]
    public async Task TestImportAcceptsEdmTypeNames()
    {
        await ImportAsync("""{"PartitionKey":"partition","RowKey":"row","date":"2026-01-01T00:00:00Z","date@type":"Edm.DateTime","id":"3f2504e0-4f89-11d3-9a0c-0305e82c3301","id@type":"Edm.Guid"}""");

        TableEntity entity = (await _tableClient.GetEntityAsync<TableEntity>("partition", "row")).Value;
        Assert.AreEqual(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero), entity["date"]);
        Assert.AreEqual(Guid.Parse("3f2504e0-4f89-11d3-9a0c-0305e82c3301"), entity["id"]);
    }

    [TestMethod]
    [DataRow("""{"PartitionKey":"p","RowKey":"r","value":"x","value@type":"Decimal"}""")]
    [DataRow("""{"PartitionKey":"p","RowKey":"r","value":{"nested":1}}""")]
    [DataRow("""{"PartitionKey":"p","RowKey":"r","value":[1,2]}""")]
    [DataRow("""{"PartitionKey":"p","RowKey":"r","value":99999999999999999999}""")]
    [DataRow("""{"PartitionKey":"p","RowKey":"r","value":1e999}""")]
    [DataRow("""{"PartitionKey":"p","RowKey":"r","value":"abc","value@type":"Double"}""")]
    public async Task TestImportRejectsUnsupportedValues(string line)
    {
        InvalidDataException exception = await Assert.ThrowsExceptionAsync<InvalidDataException>(() => ImportAsync(line));

        StringAssert.Contains(exception.Message, "'value'");
        Assert.AreEqual(0, _tableClient.Query<TableEntity>().Count());
    }

    [TestMethod]
    public async Task TestImportSplitsLargeBatchesBySize()
    {
        // Close to the maximum property size. The base64 bytes and the raw umlauts take up to six bytes per
        // character in the request, so 100 rows are far over the limit of 4 MiB per transaction.
        byte[] binary = new byte[60_000];
        Array.Fill(binary, (byte)0xFB);
        string umlauts = new('ü', 30_000);

        StringBuilder builder = new();
        for (int i = 0; i < 100; i++)
        {
            string value = i % 2 == 0 ? umlauts : Convert.ToBase64String(binary);
            string type = i % 2 == 0 ? "String" : "Binary";
            builder.AppendLine($$"""{"PartitionKey":"partition","RowKey":"row-{{i:000}}","value":"{{value}}","value@type":"{{type}}"}""");
        }

        await ImportAsync(builder.ToString());

        List<TableEntity> rows = await _tableClient.GetAllEntitiesAsync<TableEntity>();
        Assert.AreEqual(100, rows.Count);
        Assert.AreEqual(umlauts, rows[0].GetString("value"));
        CollectionAssert.AreEqual(binary, rows[1].GetBinary("value"));
    }

    [TestMethod]
    public async Task TestImportCanBeRepeatedWithUpsert()
    {
        StringBuilder builder = new();
        for (int i = 0; i < 150; i++)
        {
            builder.AppendLine($$"""{"PartitionKey":"partition","RowKey":"row-{{i:000}}","value":{{i}},"value@type":"Int32"}""");
        }
        string json = builder.ToString();

        // leaves the first 120 rows behind, like an import that was interrupted
        await ImportAsync(string.Join('\n', json.Split('\n').Take(120)));
        await Assert.ThrowsExceptionAsync<TableTransactionFailedException>(() => ImportAsync(json));

        await ImportAsync(json, TableTransactionActionType.UpsertReplace);

        List<TableEntity> rows = await _tableClient.GetAllEntitiesAsync<TableEntity>();
        Assert.AreEqual(150, rows.Count);
    }

    [TestMethod]
    [DataRow(TableTransactionActionType.UpsertReplace, false)]
    [DataRow(TableTransactionActionType.UpsertMerge, true)]
    [DataRow(TableTransactionActionType.UpdateReplace, false)]
    [DataRow(TableTransactionActionType.UpdateMerge, true)]
    public async Task TestImportActionTypes(TableTransactionActionType actionType, bool keepsOtherProperties)
    {
        _tableClient.AddEntity(new TableEntity("partition", "row") { { "value", 0 }, { "other", "existing" } });

        // the last of several lines for the same row wins
        await ImportAsync("""
            {"PartitionKey":"partition","RowKey":"row","value":1}
            {"PartitionKey":"partition","RowKey":"row","value":2}
            """, actionType);

        TableEntity entity = (await _tableClient.GetEntityAsync<TableEntity>("partition", "row")).Value;
        Assert.AreEqual(2, entity["value"]);
        Assert.AreEqual(keepsOtherProperties, entity.ContainsKey("other"));
    }

    [TestMethod]
    public async Task TestImportRejectsDeleteAction()
    {
        await Assert.ThrowsExceptionAsync<ArgumentOutOfRangeException>(() => ImportAsync("""{"PartitionKey":"p","RowKey":"r"}""", TableTransactionActionType.Delete));
    }

    [TestMethod]
    public async Task TestImportReadsDatesWithoutOffsetAsUtc()
    {
        // only fails for a local time zone other than UTC, e.g. when run with TZ=America/New_York
        await ImportAsync("""{"PartitionKey":"partition","RowKey":"row","local":"2026-06-01T08:00:00","local@type":"DateTime","offset":"2026-06-01T08:00:00+02:00","offset@type":"DateTime"}""");

        TableEntity entity = (await _tableClient.GetEntityAsync<TableEntity>("partition", "row")).Value;
        Assert.AreEqual(new DateTimeOffset(2026, 6, 1, 8, 0, 0, TimeSpan.Zero), entity["local"]);
        Assert.AreEqual(new DateTimeOffset(2026, 6, 1, 6, 0, 0, TimeSpan.Zero), entity["offset"]);
    }

    private async Task ImportAsync(string json, TableTransactionActionType? actionType = null)
    {
        using StringReader reader = new(json);
        if (actionType is null)
        {
            await _tableClient.ImportJSONAsync(reader);
        }
        else
        {
            await _tableClient.ImportJSONAsync(reader, actionType.Value);
        }
    }

    private static JsonObject ParseLine(string[] lines, string rowKey)
    {
        foreach (string line in lines)
        {
            JsonObject row = JsonNode.Parse(line)!.AsObject();
            if (row["RowKey"]?.GetValue<string>() == rowKey)
            {
                return row;
            }
        }

        throw new InvalidOperationException($"No exported row found for RowKey '{rowKey}'.");
    }

    private static string RandomTableName()
    {
        return "t" + Guid.NewGuid().ToString("N");
    }

    private static async Task<string> ExportToStringAsync(Func<TextWriter, Task> export)
    {
        using StringWriter writer = new(CultureInfo.InvariantCulture);
        await export(writer);
        return writer.ToString();
    }

    private void CreateTestData(TableClient? targetTableClient = null)
    {
        TableClient tableClient = targetTableClient ?? _tableClient;
        if (tableClient is null)
            return;

        // supported property types
        // https://learn.microsoft.com/en-us/rest/api/storageservices/Understanding-the-Table-Service-Data-Model#property-types

        // binary
        TableEntity binaryEntity = new("partition", "01-binary");
        byte[] binary = Encoding.UTF8.GetBytes("binary");
        binaryEntity.Add("binary", binary);
        tableClient.AddEntity(binaryEntity);

        // bool
        TableEntity boolEntity = new("partition", "02-bool")
        {
            { "bool", true }
        };
        tableClient.AddEntity(boolEntity);

        // datetime
        TableEntity dateTimeEntity = new("partition", "03-datetime");
        DateTime dateTime = new(2020, 1, 1, 1, 1, 1, DateTimeKind.Utc);
        dateTimeEntity.Add("datetime", dateTime);
        tableClient.AddEntity(dateTimeEntity);

        // datetimeoffset
        TableEntity dateTimeOffsetEntity = new("partition", "04-datetimeoffset");
        DateTimeOffset dateTimeOffset = new(2020, 1, 1, 1, 1, 1, TimeSpan.FromHours(2));
        dateTimeOffsetEntity.Add("datetimeoffset", dateTimeOffset);
        tableClient.AddEntity(dateTimeOffsetEntity);

        // double
        TableEntity doubleEntity = new("partition", "05-double")
        {
            { "double", 1.1 }
        };
        tableClient.AddEntity(doubleEntity);

        // guid
        TableEntity guidEntity = new("partition", "06-guid");
        Guid guid = Guid.NewGuid();
        guidEntity.Add("guid", guid);
        tableClient.AddEntity(guidEntity);

        // int32
        TableEntity intEntity = new("partition", "07-int")
        {
            { "int", 1 }
        };
        tableClient.AddEntity(intEntity);

        // int64
        TableEntity longEntity = new("partition", "08-long")
        {
            { "long", 1L }
        };
        tableClient.AddEntity(longEntity);

        // special chars
        TableEntity specialCharsEntity = new("partition", "09-specialChars")
        {
            { "specialChars", specialChars }
        };
        tableClient.AddEntity(specialCharsEntity);

        // quotes
        TableEntity quotesEntity = new("partition", "10-quotes")
        {
            { "quotes",  "string with \"quotes\""}
        };
        tableClient.AddEntity(quotesEntity);
    }

    [TestCleanup]
    public void Cleanup()
    {
        if (_tableClient is null)
            return;

        _tableClient.Delete();
    }
}
