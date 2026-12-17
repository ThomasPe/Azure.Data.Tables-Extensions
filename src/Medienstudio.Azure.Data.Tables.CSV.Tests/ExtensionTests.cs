using Azure.Data.Tables;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using CsvHelper;
using Microsoft.Extensions.Logging;
using Medienstudio.Azure.Data.Tables.Extensions;
using System.Globalization;
using System.Text;

namespace Medienstudio.Azure.Data.Tables.CSV.Tests;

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
        using StreamWriter writer = File.CreateText("test.csv");
        await _tableClient.ExportCSVAsync(writer);
        Assert.IsTrue(File.Exists("test.csv"));

        string[] lines = File.ReadAllLines("test.csv");
        Assert.AreEqual(11, lines.Length);

        // header
        Assert.AreEqual("PartitionKey,RowKey,Timestamp,binary,binary@type,bool,bool@type,datetime,datetime@type,datetimeoffset,datetimeoffset@type,double,double@type,guid,guid@type,int,int@type,long,long@type,specialChars,specialChars@type,quotes,quotes@type", lines[0]);

        // data
        string[] dataBinary = lines[1].Split(',');
        Assert.AreEqual("partition", dataBinary[0]);
        Assert.AreEqual("01-binary", dataBinary[1]);
        Assert.AreEqual("YmluYXJ5", dataBinary[3]);
        Assert.AreEqual("Binary", dataBinary[4]);

        string[] dataBool = lines[2].Split(',');
        Assert.AreEqual("partition", dataBool[0]);
        Assert.AreEqual("02-bool", dataBool[1]);
        Assert.AreEqual("true", dataBool[5]);
        Assert.AreEqual("Boolean", dataBool[6]);

        string[] dataDateTime = lines[3].Split(',');
        Assert.AreEqual("partition", dataDateTime[0]);
        Assert.AreEqual("2020-01-01T01:01:01Z", dataDateTime[7]);
        Assert.AreEqual("DateTime", dataDateTime[8]);

        string[] dataDateTimeOffset = lines[4].Split(',');
        Assert.AreEqual("partition", dataDateTimeOffset[0]);
        Assert.AreEqual("2019-12-31T23:01:01Z", dataDateTimeOffset[9]);
        Assert.AreEqual("DateTime", dataDateTimeOffset[10]);

        string[] dataDouble = lines[5].Split(',');
        Assert.AreEqual("partition", dataDouble[0]);
        Assert.AreEqual("05-double", dataDouble[1]);
        Assert.AreEqual("1.1", dataDouble[11]);
        Assert.AreEqual("Double", dataDouble[12]);

        string[] dataGuid = lines[6].Split(',');
        Assert.AreEqual("partition", dataGuid[0]);
        Assert.AreEqual("06-guid", dataGuid[1]);
        Assert.IsTrue(Guid.TryParse(dataGuid[13], out _));
        Assert.AreEqual("Guid", dataGuid[14]);

        string[] dataInt = lines[7].Split(',');
        Assert.AreEqual("partition", dataInt[0]);
        Assert.AreEqual("07-int", dataInt[1]);
        Assert.AreEqual("1", dataInt[15]);
        Assert.AreEqual("Int32", dataInt[16]);

        string[] dataLong = lines[8].Split(',');
        Assert.AreEqual("partition", dataLong[0]);
        Assert.AreEqual("08-long", dataLong[1]);
        Assert.AreEqual("1", dataLong[17]);
        Assert.AreEqual("Int64", dataLong[18]);

        string[] dataSpecialChars = lines[9].Split(',');
        Assert.AreEqual("partition", dataSpecialChars[0]);
        Assert.AreEqual("09-specialChars", dataSpecialChars[1]);
        Assert.AreEqual(specialChars, dataSpecialChars[19]);
        Assert.AreEqual("String", dataSpecialChars[20]);

        string[] dataQuotes = lines[10].Split(',');
        Assert.AreEqual("partition", dataQuotes[0]);
        Assert.AreEqual("10-quotes", dataQuotes[1]);
        // string is wrapped in quotes and included quotes are escaped with double quotes ""
        Assert.AreEqual("\"string with \"\"quotes\"\"\"", dataQuotes[21]);
        Assert.AreEqual("String", dataQuotes[22]);
    }

    [TestMethod]
    public async Task TestExportAzureBlob()
    {
        CreateTestData();
        BlobContainerClient containerClient = new(ConnectionString, "testcontainer");
        containerClient.CreateIfNotExists();
        BlobClient blobClient = containerClient.GetBlobClient("test.csv");

        Stream stream = await blobClient.OpenWriteAsync(true, new BlobOpenWriteOptions() { HttpHeaders = new BlobHttpHeaders { ContentType = "text/csv" } });
        using StreamWriter writer = new(stream);

        await _tableClient.ExportCSVAsync(writer);
        Assert.IsTrue(await blobClient.ExistsAsync());
    }

    [TestMethod]
    public async Task TestExportWithSchema()
    {
        CreateTestData();
        CsvExportSchema schema = await _tableClient.GetCSVExportSchemaAsync();
        CollectionAssert.AreEqual(new[] { "binary", "bool", "datetime", "datetimeoffset", "double", "guid", "int", "long", "specialChars", "quotes" }, schema.Properties.ToArray());

        string defaultExport = await ExportToStringAsync(writer => _tableClient.ExportCSVAsync(writer));
        string schemaExport = await ExportToStringAsync(writer => _tableClient.ExportCSVAsync(writer, schema));

        string header = schemaExport.Split("\r\n")[0];
        Assert.AreEqual("PartitionKey,RowKey,Timestamp,binary,binary@type,bool,bool@type,datetime,datetime@type,datetimeoffset,datetimeoffset@type,double,double@type,guid,guid@type,int,int@type,long,long@type,specialChars,specialChars@type,quotes,quotes@type", header);
        Assert.AreEqual(defaultExport, schemaExport);
    }

    [TestMethod]
    public async Task TestExportInMemory()
    {
        CreateTestData();
        string defaultExport = await ExportToStringAsync(writer => _tableClient.ExportCSVAsync(writer));
        string inMemoryExport = await ExportToStringAsync(writer => _tableClient.ExportCSVInMemoryAsync(writer));

        string[] lines = inMemoryExport.Split("\r\n", StringSplitOptions.RemoveEmptyEntries);
        Assert.AreEqual(11, lines.Length);
        Assert.AreEqual("PartitionKey,RowKey,Timestamp,binary,binary@type,bool,bool@type,datetime,datetime@type,datetimeoffset,datetimeoffset@type,double,double@type,guid,guid@type,int,int@type,long,long@type,specialChars,specialChars@type,quotes,quotes@type", lines[0]);
        Assert.AreEqual(defaultExport, inMemoryExport);
    }

    [TestMethod]
    public async Task TestExportEmptyTable()
    {
        CsvExportSchema schema = await _tableClient.GetCSVExportSchemaAsync();
        Assert.AreEqual(0, schema.Properties.Count);

        string defaultExport = await ExportToStringAsync(writer => _tableClient.ExportCSVAsync(writer));
        string schemaExport = await ExportToStringAsync(writer => _tableClient.ExportCSVAsync(writer, schema));
        string inMemoryExport = await ExportToStringAsync(writer => _tableClient.ExportCSVInMemoryAsync(writer));

        Assert.AreEqual("PartitionKey,RowKey,Timestamp\r\n", defaultExport);
        Assert.AreEqual(defaultExport, schemaExport);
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

        CsvExportSchema schema = await _tableClient.GetCSVExportSchemaAsync();
        CollectionAssert.AreEqual(new[] { "value" }, schema.Properties.ToArray());

        string export = await ExportToStringAsync(writer => _tableClient.ExportCSVAsync(writer));
        Assert.IsFalse(export.Contains("odata.etag", StringComparison.Ordinal));
    }

    [TestMethod]
    public async Task TestExportDetectsSchemaDrift()
    {
        _tableClient.AddEntity(new TableEntity("partition", "initial") { { "known", "value" } });
        using MutatingStringWriter writer = new(() => _tableClient.AddEntity(new TableEntity("partition", "new") { { "unknown", "value" } }));

        await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => _tableClient.ExportCSVAsync(writer));
    }

    [TestMethod]
    public async Task TestExportWithIncompleteSchema()
    {
        TableEntity entity = new("partition", "incomplete")
        {
            { "value", 1 }
        };
        _tableClient.AddEntity(entity);

        await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => _tableClient.ExportCSVAsync(TextWriter.Null, new CsvExportSchema([])));
    }

    [TestMethod]
    public async Task TestStoredCsvExportSchema()
    {
        TableClient metadataTableClient = _tableServiceClient.GetTableClient(RandomTableName());
        metadataTableClient.CreateIfNotExists();
        try
        {
            Assert.IsNull(await _tableClient.GetStoredCSVExportSchemaAsync(metadataTableClient));

            CsvExportSchema schema = new(["first", "second"]);
            await _tableClient.StoreCSVExportSchemaAsync(metadataTableClient, schema);

            CsvExportSchema? storedSchema = await _tableClient.GetStoredCSVExportSchemaAsync(metadataTableClient);
            Assert.IsNotNull(storedSchema);
            CollectionAssert.AreEqual(schema.Properties.ToArray(), storedSchema.Properties.ToArray());

            CsvExportSchema replacementSchema = new(["replacement"]);
            await _tableClient.StoreCSVExportSchemaAsync(metadataTableClient, replacementSchema);

            storedSchema = await _tableClient.GetStoredCSVExportSchemaAsync(metadataTableClient);
            Assert.IsNotNull(storedSchema);
            CollectionAssert.AreEqual(replacementSchema.Properties.ToArray(), storedSchema.Properties.ToArray());
        }
        finally
        {
            metadataTableClient.Delete();
        }
    }

    [TestMethod]
    public async Task TestStoredCsvExportSchemaRequiresSeparateTable()
    {
        CsvExportSchema schema = new([]);

        await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => _tableClient.StoreCSVExportSchemaAsync(_tableClient, schema));
        await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => _tableClient.GetStoredCSVExportSchemaAsync(_tableClient));
    }

    [TestMethod]
    public async Task TestGetStoredCsvExportSchemaThrowsWhenSchemaJsonMissing()
    {
        TableClient metadataTableClient = _tableServiceClient.GetTableClient(RandomTableName());
        metadataTableClient.CreateIfNotExists();
        try
        {
            await _tableClient.StoreCSVExportSchemaAsync(metadataTableClient, new CsvExportSchema(["value"]));
            TableEntity metadata = await GetSingleMetadataEntityAsync(metadataTableClient);

            // replace the entity without a SchemaJson property
            await metadataTableClient.UpsertEntityAsync(new TableEntity(metadata.PartitionKey, metadata.RowKey), TableUpdateMode.Replace);

            await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => _tableClient.GetStoredCSVExportSchemaAsync(metadataTableClient));
        }
        finally
        {
            metadataTableClient.Delete();
        }
    }

    [TestMethod]
    public async Task TestGetStoredCsvExportSchemaThrowsWhenSchemaJsonIsMalformed()
    {
        TableClient metadataTableClient = _tableServiceClient.GetTableClient(RandomTableName());
        metadataTableClient.CreateIfNotExists();
        try
        {
            await _tableClient.StoreCSVExportSchemaAsync(metadataTableClient, new CsvExportSchema(["value"]));
            TableEntity metadata = await GetSingleMetadataEntityAsync(metadataTableClient);

            TableEntity corrupted = new(metadata.PartitionKey, metadata.RowKey) { ["SchemaJson"] = "not-json" };
            await metadataTableClient.UpsertEntityAsync(corrupted, TableUpdateMode.Replace);

            await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => _tableClient.GetStoredCSVExportSchemaAsync(metadataTableClient));
        }
        finally
        {
            metadataTableClient.Delete();
        }
    }

    [TestMethod]
    public async Task TestGetStoredCsvExportSchemaThrowsWhenStoredPropertiesAreInvalid()
    {
        TableClient metadataTableClient = _tableServiceClient.GetTableClient(RandomTableName());
        metadataTableClient.CreateIfNotExists();
        try
        {
            await _tableClient.StoreCSVExportSchemaAsync(metadataTableClient, new CsvExportSchema(["value"]));
            TableEntity metadata = await GetSingleMetadataEntityAsync(metadataTableClient);

            // "PartitionKey" is a reserved property name that CsvExportSchema rejects
            TableEntity corrupted = new(metadata.PartitionKey, metadata.RowKey) { ["SchemaJson"] = "[\"PartitionKey\"]" };
            await metadataTableClient.UpsertEntityAsync(corrupted, TableUpdateMode.Replace);

            await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => _tableClient.GetStoredCSVExportSchemaAsync(metadataTableClient));
        }
        finally
        {
            metadataTableClient.Delete();
        }
    }

    private static async Task<TableEntity> GetSingleMetadataEntityAsync(TableClient metadataTableClient)
    {
        await foreach (TableEntity entity in metadataTableClient.QueryAsync<TableEntity>())
        {
            return entity;
        }

        throw new InvalidOperationException("Expected a stored metadata entity.");
    }

    [TestMethod]
    public void TestCsvExportSchemaValidation()
    {
        Assert.ThrowsException<ArgumentNullException>(() => new CsvExportSchema(null!));
        Assert.ThrowsException<ArgumentException>(() => new CsvExportSchema(new string[] { null! }));
        Assert.ThrowsException<ArgumentException>(() => new CsvExportSchema([" "]));
        Assert.ThrowsException<ArgumentException>(() => new CsvExportSchema(["value", "value"]));
        Assert.ThrowsException<ArgumentException>(() => new CsvExportSchema(["PartitionKey"]));
        Assert.ThrowsException<ArgumentException>(() => new CsvExportSchema(["RowKey"]));
        Assert.ThrowsException<ArgumentException>(() => new CsvExportSchema(["Timestamp"]));
        Assert.ThrowsException<ArgumentException>(() => new CsvExportSchema(["odata.etag"]));
    }

    [TestMethod]
    public async Task TestImportFile()
    {
        TableClient sourceTableClient = _tableServiceClient.GetTableClient(RandomTableName());
        sourceTableClient.CreateIfNotExists();
        string sourceCsv;
        try
        {
            CreateTestData(sourceTableClient);
            sourceCsv = await ExportToStringAsync(writer => sourceTableClient.ExportCSVAsync(writer));
        }
        finally
        {
            sourceTableClient.Delete();
        }

        using StringReader reader = new(sourceCsv);
        await _tableClient.ImportCSVAsync(reader);

        string outputCsv = await ExportToStringAsync(writer => _tableClient.ExportCSVAsync(writer));

        using StringReader reader1 = new(sourceCsv);
        using CsvReader csv1 = new(reader1, CultureInfo.InvariantCulture);
        csv1.Read();
        csv1.ReadHeader();

        using StringReader reader2 = new(outputCsv);
        using CsvReader csv2 = new(reader2, CultureInfo.InvariantCulture);
        csv2.Read();
        csv2.ReadHeader();

        while (csv1.Read())
        {
            csv2.Read();

            int i = 0;
            while (csv1.TryGetField(i, out string? field1))
            {
                string? label1 = csv1.HeaderRecord?[i];
                if (label1 == "Timestamp")
                {
                    i++;
                    continue;
                }
                string? field2 = csv2.GetField(i);
                Assert.AreEqual(field1, field2);
                i++;
            }
        }
    }

    [TestMethod]
    public async Task TestImportBatch()
    {
        using StreamReader reader = new("test-batch.csv");
        await _tableClient.ImportCSVAsync(reader);
        List<TableEntity> rows = await _tableClient.GetAllEntitiesAsync<TableEntity>();
        Assert.AreEqual(3003, rows.Count);
    }

    [TestMethod]
    public async Task TestImportPreservesEmptyValues()
    {
        const string csvContent = "PartitionKey,RowKey,emptyString,emptyString@type,emptyBinary,emptyBinary@type,emptyInt32,emptyInt32@type\r\npartition,empty,,String,,Binary,,Int32\r\n";
        using StringReader reader = new(csvContent);

        await _tableClient.ImportCSVAsync(reader);

        TableEntity entity = (await _tableClient.GetEntityAsync<TableEntity>("partition", "empty")).Value;
        Assert.AreEqual(string.Empty, entity.GetString("emptyString"));
        CollectionAssert.AreEqual(Array.Empty<byte>(), entity.GetBinary("emptyBinary"));
        Assert.IsFalse(entity.ContainsKey("emptyInt32"));
    }

    [TestMethod]
    public async Task TestExportWithLoggingUsesDedicatedMethod()
    {
        using StringWriter writer = new(CultureInfo.InvariantCulture);
        TestLogger logger = new();

        await _tableClient.ExportCSVWithLoggingAsync(writer, logger);

        string informationLogs = string.Join(Environment.NewLine, logger.Entries.Where(entry => entry.Level == LogLevel.Information).Select(entry => entry.Message));
        Assert.IsTrue(informationLogs.Contains("Starting CSV export", StringComparison.Ordinal));
        Assert.IsTrue(informationLogs.Contains("Completed CSV export", StringComparison.Ordinal));
    }

    [TestMethod]
    public async Task TestImportTypeCoercionFailureLogsActionableContext()
    {
        const string csvContent = "PartitionKey,RowKey,value,value@type\r\npartition,row-1,not-an-int,Int32\r\n";
        using StringReader reader = new(csvContent);
        TestLogger logger = new();

        InvalidDataException exception = await Assert.ThrowsExceptionAsync<InvalidDataException>(() => _tableClient.ImportCSVAsync(reader, logger));
        Assert.IsTrue(exception.Message.Contains("row 2", StringComparison.Ordinal));
        Assert.IsTrue(exception.Message.Contains("column 'value'", StringComparison.Ordinal));

        string warningLog = string.Join(Environment.NewLine, logger.Entries.Where(x => x.Level == LogLevel.Warning).Select(x => x.Message));
        Assert.IsTrue(warningLog.Contains("type coercion error", StringComparison.Ordinal));
        Assert.IsTrue(warningLog.Contains("declared type Int32", StringComparison.Ordinal));
    }

    [TestMethod]
    public async Task TestImportDuplicateColumnLogsColumnError()
    {
        const string csvContent = "PartitionKey,RowKey,value,value@type,value,value@type\r\npartition,row-1,first,String,second,String\r\n";
        using StringReader reader = new(csvContent);
        TestLogger logger = new();

        InvalidDataException exception = await Assert.ThrowsExceptionAsync<InvalidDataException>(() => _tableClient.ImportCSVAsync(reader, logger));
        Assert.IsTrue(exception.Message.Contains("column 'value'", StringComparison.Ordinal));

        string warningLog = string.Join(Environment.NewLine, logger.Entries.Where(entry => entry.Level == LogLevel.Warning).Select(entry => entry.Message));
        Assert.IsTrue(warningLog.Contains("invalid column value", StringComparison.Ordinal));
        Assert.IsFalse(warningLog.Contains("type coercion error", StringComparison.Ordinal));
    }

    [TestMethod]
    public async Task TestImportMissingHeaderLogsWarning()
    {
        const string csvContent = "PartitionKey,RowKey\r\npartition,row-1,unexpected-extra-field\r\n";
        using StringReader reader = new(csvContent);
        TestLogger logger = new();

        InvalidDataException exception = await Assert.ThrowsExceptionAsync<InvalidDataException>(() => _tableClient.ImportCSVAsync(reader, logger));
        Assert.IsTrue(exception.Message.Contains("header", StringComparison.OrdinalIgnoreCase));

        string warningLog = string.Join(Environment.NewLine, logger.Entries.Where(x => x.Level == LogLevel.Warning).Select(x => x.Message));
        Assert.IsTrue(warningLog.Contains("missing header", StringComparison.OrdinalIgnoreCase));
    }

    [TestMethod]
    public async Task TestImportInvalidTimestampLogsWarning()
    {
        const string csvContent = "PartitionKey,RowKey,Timestamp\r\npartition,row-1,not-a-timestamp\r\n";
        using StringReader reader = new(csvContent);
        TestLogger logger = new();

        InvalidDataException exception = await Assert.ThrowsExceptionAsync<InvalidDataException>(() => _tableClient.ImportCSVAsync(reader, logger));
        Assert.IsTrue(exception.Message.Contains("row 2", StringComparison.Ordinal));
        Assert.IsTrue(exception.Message.Contains("column 'Timestamp'", StringComparison.Ordinal));

        string warningLog = string.Join(Environment.NewLine, logger.Entries.Where(x => x.Level == LogLevel.Warning).Select(x => x.Message));
        Assert.IsTrue(warningLog.Contains("invalid Timestamp value", StringComparison.Ordinal));
    }

    [TestMethod]
    public async Task TestImportDoesNotEmitTableOperationLifecycleLogs()
    {
        const string csvContent = "PartitionKey,RowKey\r\npartition,row-1\r\n";
        using StringReader reader = new(csvContent);
        TestLogger logger = new();

        await _tableClient.ImportCSVAsync(reader, logger);

        string informationLogs = string.Join(Environment.NewLine, logger.Entries.Where(entry => entry.Level == LogLevel.Information).Select(entry => entry.Message));
        Assert.IsFalse(informationLogs.Contains("Adding entities", StringComparison.Ordinal));
        Assert.IsFalse(informationLogs.Contains("Starting batched table transaction", StringComparison.Ordinal));
    }

    [TestMethod]
    public async Task TestImportAseFirstRowTypeAnnotations()
    {
        Guid guid1 = Guid.Parse("265356db-d41d-463b-bc10-310bd43a019e");
        Guid guid2 = Guid.Parse("a1b2c3d4-e5f6-4789-abcd-ef0123456789");
        string csvContent = string.Join("\r\n",
            "PartitionKey,RowKey,count,count@type,bigNum,bigNum@type,price,price@type,flag,flag@type,when,when@type,id,id@type,data,data@type,code,code@type,sparse,sparse@type",
            $"p1,r1,42,Int32,9000000000,Int64,1.5,Double,true,Boolean,2020-01-01T01:01:01Z,DateTime,{guid1},Guid,YmluYXJ5,Binary,00123,String,,",
            $"p1,r2,99,,9000000001,,2.75,,false,,2021-02-03T04:05:06.123Z,,{guid2},,YWJj,,00456,,99.5,",
            "p1,r3,,,,,,,,,,,,,,,,,,",
            "");

        using StringReader reader = new(csvContent);
        await _tableClient.ImportCSVAsync(reader, new CsvImportOptions { InferTypes = true });

        TableEntity row1 = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r1")).Value;
        Assert.AreEqual(42, row1.GetInt32("count"));
        Assert.AreEqual(9000000000L, row1.GetInt64("bigNum"));
        Assert.AreEqual(1.5, row1.GetDouble("price"));
        Assert.AreEqual(true, row1.GetBoolean("flag"));
        Assert.AreEqual(new DateTimeOffset(2020, 1, 1, 1, 1, 1, TimeSpan.Zero), row1.GetDateTimeOffset("when"));
        Assert.AreEqual(guid1, row1.GetGuid("id"));
        CollectionAssert.AreEqual(Encoding.UTF8.GetBytes("binary"), row1.GetBinary("data"));
        Assert.AreEqual("00123", row1.GetString("code"));
        Assert.IsFalse(row1.ContainsKey("sparse"));

        TableEntity row2 = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r2")).Value;
        Assert.AreEqual(99, row2.GetInt32("count"));
        Assert.AreEqual(9000000001L, row2.GetInt64("bigNum"));
        Assert.AreEqual(2.75, row2.GetDouble("price"));
        Assert.AreEqual(false, row2.GetBoolean("flag"));
        Assert.AreEqual(new DateTimeOffset(2021, 2, 3, 4, 5, 6, 123, TimeSpan.Zero), row2.GetDateTimeOffset("when"));
        Assert.AreEqual(guid2, row2.GetGuid("id"));
        CollectionAssert.AreEqual(Encoding.UTF8.GetBytes("abc"), row2.GetBinary("data"));
        // Leading-zero string stays String because row 1 declared code@type = String
        Assert.AreEqual("00456", row2.GetString("code"));
        // Sparse property absent on row 1 is inferred on row 2
        Assert.AreEqual(99.5, row2.GetDouble("sparse"));

        // Row 3 has empty cells with empty @type -> sparse properties must NOT be created
        TableEntity row3 = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r3")).Value;
        Assert.IsFalse(row3.ContainsKey("count"));
        Assert.IsFalse(row3.ContainsKey("code"));
        Assert.IsFalse(row3.ContainsKey("data"));
        Assert.IsFalse(row3.ContainsKey("sparse"));
    }

    [TestMethod]
    public async Task TestImportAseNoTypeAnnotationsWithTypeInference()
    {
        Guid guid = Guid.Parse("265356db-d41d-463b-bc10-310bd43a019e");
        string csvContent = string.Join("\r\n",
            "PartitionKey,RowKey,flag,id,dtNoFrac,dtWithFrac,intVal,longVal,doubleVal,sciVal,word4,word8",
            $"p1,r1,true,{guid},2020-01-01T01:01:01Z,2023-02-14T18:04:21.2458108Z,-42,9000000000,3.14,1.5e-2,test,JohnDeere",
            "");

        using StringReader reader = new(csvContent);
        await _tableClient.ImportCSVAsync(reader, new CsvImportOptions { InferTypes = true });

        TableEntity entity = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r1")).Value;
        Assert.AreEqual(true, entity.GetBoolean("flag"));
        Assert.AreEqual(guid, entity.GetGuid("id"));
        Assert.AreEqual(new DateTimeOffset(2020, 1, 1, 1, 1, 1, TimeSpan.Zero), entity.GetDateTimeOffset("dtNoFrac"));
        Assert.AreEqual(DateTimeOffset.Parse("2023-02-14T18:04:21.2458108Z", CultureInfo.InvariantCulture), entity.GetDateTimeOffset("dtWithFrac"));
        Assert.AreEqual(-42, entity.GetInt32("intVal"));
        Assert.AreEqual(9000000000L, entity.GetInt64("longVal"));
        Assert.AreEqual(3.14, entity.GetDouble("doubleVal"));
        Assert.AreEqual(0.015, entity.GetDouble("sciVal"));
        // Plain words must remain String (never misclassified as Binary)
        Assert.AreEqual("test", entity.GetString("word4"));
        Assert.AreEqual("JohnDeere", entity.GetString("word8"));
    }

    [TestMethod]
    public async Task TestImportAseNoTypeAnnotationsWithoutInference()
    {
        const string csvContent = "PartitionKey,RowKey,flag,intVal,doubleVal,code,code@type\r\np1,r1,true,42,3.14,00123,\r\n";
        using StringReader reader = new(csvContent);

        // Default ImportCSVAsync preserves unannotated values as String for backwards compatibility
        await _tableClient.ImportCSVAsync(reader);

        TableEntity entity = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r1")).Value;
        Assert.AreEqual("true", entity.GetString("flag"));
        Assert.AreEqual("42", entity.GetString("intVal"));
        Assert.AreEqual("3.14", entity.GetString("doubleVal"));
        Assert.AreEqual("00123", entity.GetString("code"));
    }

    [TestMethod]
    public async Task TestImportCarriedForwardTypeFallsBackOnMixedColumn()
    {
        const string csvContent = "PartitionKey,RowKey,count,count@type\r\np1,r1,42,Int32\r\np1,r2,abc,\r\np1,r3,99,\r\n";
        using StringReader reader = new(csvContent);

        await _tableClient.ImportCSVAsync(reader);

        TableEntity row1 = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r1")).Value;
        TableEntity row2 = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r2")).Value;
        TableEntity row3 = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r3")).Value;
        Assert.AreEqual(42, row1.GetInt32("count"));
        Assert.AreEqual("abc", row2.GetString("count"));
        Assert.AreEqual(99, row3.GetInt32("count"));
    }

    [TestMethod]
    public async Task TestImportTypeInferencePreservesDataAndRespectsBounds()
    {
        string csvContent = string.Join("\r\n",
            "PartitionKey,RowKey,zip,phone,hugeInt,md5,earlyDate,preMinDate,minDate,leadingZeroFloat,plusFloat",
            "p1,r1,00123,+4915112345678,99999999999999999999,d41d8cd98f00b204e9800998ecf8427e,0001-01-01T00:00:00Z,1600-12-31T23:59:59Z,1601-01-01T00:00:00Z,001.5,+1.5",
            "");

        using StringReader reader = new(csvContent);
        await _tableClient.ImportCSVAsync(reader, new CsvImportOptions { InferTypes = true });

        TableEntity entity = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r1")).Value;
        Assert.AreEqual("00123", entity.GetString("zip"));
        Assert.AreEqual("+4915112345678", entity.GetString("phone"));
        Assert.AreEqual("99999999999999999999", entity.GetString("hugeInt"));
        Assert.AreEqual("d41d8cd98f00b204e9800998ecf8427e", entity.GetString("md5"));
        Assert.AreEqual("0001-01-01T00:00:00Z", entity.GetString("earlyDate"));
        Assert.AreEqual("1600-12-31T23:59:59Z", entity.GetString("preMinDate"));
        Assert.AreEqual(new DateTimeOffset(1601, 1, 1, 0, 0, 0, TimeSpan.Zero), entity.GetDateTimeOffset("minDate"));
        Assert.AreEqual("001.5", entity.GetString("leadingZeroFloat"));
        Assert.AreEqual("+1.5", entity.GetString("plusFloat"));
    }

    [TestMethod]
    public async Task TestLegacyNullLoggerOverloadsAreUnambiguous()
    {
        const string csvContent = "PartitionKey,RowKey,value,value@type\r\np1,r1,hello,String\r\n";
        using StringReader reader = new(csvContent);

        await _tableClient.ImportCSVAsync(reader, null);

        CsvExportSchema schema = await _tableClient.GetCSVExportSchemaAsync();
        using StringWriter inMemoryWriter = new(CultureInfo.InvariantCulture);
        await _tableClient.ExportCSVInMemoryAsync(inMemoryWriter, null);

        using StringWriter schemaWriter = new(CultureInfo.InvariantCulture);
        await _tableClient.ExportCSVAsync(schemaWriter, schema, null);

        Assert.AreEqual(inMemoryWriter.ToString(), schemaWriter.ToString());
    }

    [TestMethod]
    public async Task TestImportODataTypeSuffixEdmPrefixAndWhitespace()
    {
        Guid guid = Guid.Parse("265356db-d41d-463b-bc10-310bd43a019e");
        string csvContent = string.Join("\r\n",
            "PartitionKey,RowKey,intVal,intVal@odata.type,longVal,longVal@odata.type,boolVal,boolVal@odata.type,doubleVal,doubleVal@odata.type,dateVal,dateVal@odata.type,guidVal,guidVal@odata.type,binVal,binVal@odata.type,strVal,strVal@odata.type,quotedStr,quotedStr@odata.type",
            $"p1,r1, 42 , Edm.Int32 ,9000000000,Edm.Int64,true,Edm.Boolean,2.5,Edm.Double,2020-01-01T01:01:01Z,Edm.DateTime,{guid},Edm.Guid,YmluYXJ5,Edm.Binary, padded ,Edm.String,\" kept \",Edm.String",
            "");

        using StringReader reader = new(csvContent);
        await _tableClient.ImportCSVAsync(reader, new CsvImportOptions { TrimFields = true });

        TableEntity entity = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r1")).Value;
        Assert.AreEqual(42, entity.GetInt32("intVal"));
        Assert.AreEqual(9000000000L, entity.GetInt64("longVal"));
        Assert.AreEqual(true, entity.GetBoolean("boolVal"));
        Assert.AreEqual(2.5, entity.GetDouble("doubleVal"));
        Assert.AreEqual(new DateTimeOffset(2020, 1, 1, 1, 1, 1, TimeSpan.Zero), entity.GetDateTimeOffset("dateVal"));
        Assert.AreEqual(guid, entity.GetGuid("guidVal"));
        CollectionAssert.AreEqual(Encoding.UTF8.GetBytes("binary"), entity.GetBinary("binVal"));
        Assert.AreEqual("padded", entity.GetString("strVal"));
        Assert.AreEqual(" kept ", entity.GetString("quotedStr"));
    }

    [TestMethod]
    public async Task TestImportConflictingTypeAnnotationColumnsThrows()
    {
        const string csvContent = "PartitionKey,RowKey,value,value@type,value@odata.type\r\np1,r1,1,Int32,Edm.Int32\r\n";
        using StringReader reader = new(csvContent);
        TestLogger logger = new();

        InvalidDataException exception = await Assert.ThrowsExceptionAsync<InvalidDataException>(() => _tableClient.ImportCSVAsync(reader, logger));
        Assert.IsTrue(exception.Message.Contains("value@odata.type", StringComparison.Ordinal));
    }

    [TestMethod]
    public async Task TestExportAndImportWithSemicolonDelimiter()
    {
        TableClient sourceTableClient = _tableServiceClient.GetTableClient(RandomTableName());
        sourceTableClient.CreateIfNotExists();
        string exported;
        try
        {
            sourceTableClient.AddEntity(new TableEntity("p1", "r1")
            {
                ["count"] = 7,
                ["text"] = "hello, world; with semicolon",
                ["flag"] = true
            });

            CsvExportOptions exportOptions = new()
            {
                Delimiter = ";",
                TypeAnnotations = CsvTypeAnnotations.First,
                IncludeTimestamps = false
            };

            exported = await ExportToStringAsync(writer => sourceTableClient.ExportCSVAsync(writer, exportOptions));
        }
        finally
        {
            sourceTableClient.Delete();
        }

        string[] lines = exported.Split("\r\n", StringSplitOptions.RemoveEmptyEntries);
        Assert.AreEqual("PartitionKey;RowKey;count;count@type;text;text@type;flag;flag@type", lines[0]);
        Assert.AreEqual("p1;r1;7;Int32;\"hello, world; with semicolon\";String;true;Boolean", lines[1]);

        using StringReader reader = new(exported);
        await _tableClient.ImportCSVAsync(reader, new CsvImportOptions { Delimiter = ";" });

        TableEntity imported = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r1")).Value;
        Assert.AreEqual(7, imported.GetInt32("count"));
        Assert.AreEqual("hello, world; with semicolon", imported.GetString("text"));
        Assert.AreEqual(true, imported.GetBoolean("flag"));
    }

    [TestMethod]
    public async Task TestExportOptionsTypeAnnotationsAndSystemColumns()
    {
        _tableClient.AddEntity(new TableEntity("p1", "r1") { ["count"] = 1, ["name"] = "a" });
        _tableClient.AddEntity(new TableEntity("p1", "r2") { ["count"] = 2, ["name"] = "b" });

        string firstExport = await ExportToStringAsync(writer => _tableClient.ExportCSVAsync(writer, new CsvExportOptions
        {
            TypeAnnotations = CsvTypeAnnotations.First,
            IncludeTimestamps = false
        }));
        string[] firstLines = firstExport.Split("\r\n", StringSplitOptions.RemoveEmptyEntries);
        Assert.AreEqual("PartitionKey,RowKey,count,count@type,name,name@type", firstLines[0]);
        Assert.AreEqual("p1,r1,1,Int32,a,String", firstLines[1]);
        Assert.AreEqual("p1,r2,2,,b,", firstLines[2]);

        string firstInMemory = await ExportToStringAsync(writer => _tableClient.ExportCSVInMemoryAsync(writer, new CsvExportOptions
        {
            TypeAnnotations = CsvTypeAnnotations.First,
            IncludeTimestamps = false
        }));
        Assert.AreEqual(firstExport, firstInMemory);

        string noneExport = await ExportToStringAsync(writer => _tableClient.ExportCSVAsync(writer, new CsvExportOptions
        {
            TypeAnnotations = CsvTypeAnnotations.None,
            IncludePartitionKeys = false,
            IncludeRowKeys = false,
            IncludeTimestamps = false
        }));
        string[] noneLines = noneExport.Split("\r\n", StringSplitOptions.RemoveEmptyEntries);
        Assert.AreEqual("count,name", noneLines[0]);
        Assert.AreEqual("1,a", noneLines[1]);
        Assert.AreEqual("2,b", noneLines[2]);
    }

    [TestMethod]
    public async Task TestExportFirstModeRoundTripsSparseMixedAndEmptyValues()
    {
        TableClient sourceTableClient = _tableServiceClient.GetTableClient(RandomTableName());
        sourceTableClient.CreateIfNotExists();
        string exported;
        try
        {
            sourceTableClient.AddEntity(new TableEntity("p1", "r1")
            {
                ["count"] = 42,
                ["comment"] = string.Empty,
                ["bin"] = Array.Empty<byte>()
            });
            sourceTableClient.AddEntity(new TableEntity("p1", "r2")
            {
                ["count"] = "abc",
                ["comment"] = string.Empty,
                ["bin"] = Array.Empty<byte>(),
                ["note"] = "true",
                ["total"] = 5L
            });
            sourceTableClient.AddEntity(new TableEntity("p1", "r3")
            {
                ["count"] = "def",
                ["note"] = "false",
                ["total"] = 6L
            });

            CsvExportOptions exportOptions = new()
            {
                TypeAnnotations = CsvTypeAnnotations.First,
                IncludeTimestamps = false
            };

            exported = await ExportToStringAsync(writer => sourceTableClient.ExportCSVAsync(writer, exportOptions));
            string inMemoryExport = await ExportToStringAsync(writer => sourceTableClient.ExportCSVInMemoryAsync(writer, exportOptions));
            Assert.AreEqual(exported, inMemoryExport);
        }
        finally
        {
            sourceTableClient.Delete();
        }

        string[] lines = exported.Split("\r\n", StringSplitOptions.RemoveEmptyEntries);
        Assert.AreEqual("PartitionKey,RowKey,count,count@type,comment,comment@type,bin,bin@type,note,note@type,total,total@type", lines[0]);
        Assert.AreEqual("p1,r1,42,Int32,,String,,Binary,,,,", lines[1]);
        Assert.AreEqual("p1,r2,abc,String,,String,,Binary,true,String,5,Int64", lines[2]);
        Assert.AreEqual("p1,r3,def,,,,,,false,,6,", lines[3]);

        using StringReader reader = new(exported);
        await _tableClient.ImportCSVAsync(reader);

        TableEntity row1 = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r1")).Value;
        Assert.AreEqual(42, row1.GetInt32("count"));
        Assert.AreEqual(string.Empty, row1.GetString("comment"));
        CollectionAssert.AreEqual(Array.Empty<byte>(), row1.GetBinary("bin"));
        Assert.IsFalse(row1.ContainsKey("note"));
        Assert.IsFalse(row1.ContainsKey("total"));

        TableEntity row2 = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r2")).Value;
        Assert.AreEqual("abc", row2.GetString("count"));
        Assert.AreEqual(string.Empty, row2.GetString("comment"));
        CollectionAssert.AreEqual(Array.Empty<byte>(), row2.GetBinary("bin"));
        Assert.AreEqual("true", row2.GetString("note"));
        Assert.AreEqual(5L, row2.GetInt64("total"));

        TableEntity row3 = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r3")).Value;
        Assert.AreEqual("def", row3.GetString("count"));
        Assert.IsFalse(row3.ContainsKey("comment"));
        Assert.IsFalse(row3.ContainsKey("bin"));
        Assert.AreEqual("false", row3.GetString("note"));
        Assert.AreEqual(6L, row3.GetInt64("total"));
    }

    [TestMethod]
    public async Task TestImportUpsertMergeAndUpsertReplace()
    {
        _tableClient.AddEntity(new TableEntity("p1", "r1")
        {
            ["existing"] = "keep-me",
            ["value"] = 1
        });

        const string mergeCsv = "PartitionKey,RowKey,value,value@type,added,added@type\r\np1,r1,2,Int32,new,String\r\n";
        using (StringReader reader = new(mergeCsv))
        {
            await _tableClient.ImportCSVAsync(reader, new CsvImportOptions { TransactionActionType = TableTransactionActionType.UpsertMerge });
        }

        TableEntity merged = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r1")).Value;
        Assert.AreEqual("keep-me", merged.GetString("existing"));
        Assert.AreEqual(2, merged.GetInt32("value"));
        Assert.AreEqual("new", merged.GetString("added"));

        const string replaceCsv = "PartitionKey,RowKey,value,value@type\r\np1,r1,3,Int32\r\n";
        using (StringReader reader = new(replaceCsv))
        {
            await _tableClient.ImportCSVAsync(reader, new CsvImportOptions { TransactionActionType = TableTransactionActionType.UpsertReplace });
        }

        TableEntity replaced = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r1")).Value;
        Assert.IsFalse(replaced.ContainsKey("existing"));
        Assert.IsFalse(replaced.ContainsKey("added"));
        Assert.AreEqual(3, replaced.GetInt32("value"));
    }

    [TestMethod]
    public async Task TestImportUpdateMergeAndUpdateReplaceRequireExistingEntity()
    {
        _tableClient.AddEntity(new TableEntity("p1", "r1")
        {
            ["existing"] = "keep-me",
            ["value"] = 1
        });

        const string updateMergeCsv = "PartitionKey,RowKey,value,value@type,added,added@type\r\np1,r1,2,Int32,new,String\r\n";
        using (StringReader reader = new(updateMergeCsv))
        {
            await _tableClient.ImportCSVAsync(reader, new CsvImportOptions { TransactionActionType = TableTransactionActionType.UpdateMerge });
        }

        TableEntity merged = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r1")).Value;
        Assert.AreEqual("keep-me", merged.GetString("existing"));
        Assert.AreEqual(2, merged.GetInt32("value"));
        Assert.AreEqual("new", merged.GetString("added"));

        const string updateReplaceCsv = "PartitionKey,RowKey,value,value@type\r\np1,r1,3,Int32\r\n";
        using (StringReader reader = new(updateReplaceCsv))
        {
            await _tableClient.ImportCSVAsync(reader, new CsvImportOptions { TransactionActionType = TableTransactionActionType.UpdateReplace });
        }

        TableEntity replaced = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r1")).Value;
        Assert.IsFalse(replaced.ContainsKey("existing"));
        Assert.IsFalse(replaced.ContainsKey("added"));
        Assert.AreEqual(3, replaced.GetInt32("value"));

        const string missingEntityCsv = "PartitionKey,RowKey,value,value@type\r\np1,missing,99,Int32\r\n";
        using (StringReader reader = new(missingEntityCsv))
        {
            await Assert.ThrowsExceptionAsync<TableTransactionFailedException>(() =>
                _tableClient.ImportCSVAsync(reader, new CsvImportOptions { TransactionActionType = TableTransactionActionType.UpdateMerge }));
        }

        using (StringReader reader = new(missingEntityCsv))
        {
            await Assert.ThrowsExceptionAsync<TableTransactionFailedException>(() =>
                _tableClient.ImportCSVAsync(reader, new CsvImportOptions { TransactionActionType = TableTransactionActionType.UpdateReplace }));
        }

        global::Azure.NullableResponse<TableEntity> missing = await _tableClient.GetEntityIfExistsAsync<TableEntity>("p1", "missing");
        Assert.IsFalse(missing.HasValue);
    }

    [TestMethod]
    public async Task TestImportAddModeRejectsDuplicateRowKeyAtomically()
    {
        const string csvContent = "PartitionKey,RowKey,value,value@type\r\np1,r1,1,Int32\r\np1,r2,2,Int32\r\np1,r1,3,Int32\r\n";
        using StringReader reader = new(csvContent);

        await Assert.ThrowsExceptionAsync<InvalidDataException>(() => _tableClient.ImportCSVAsync(reader));

        List<TableEntity> rows = await _tableClient.GetAllEntitiesAsync<TableEntity>();
        Assert.AreEqual(0, rows.Count);
    }

    [TestMethod]
    public async Task TestImportSkipsAllEmptyDelimiterOnlyRows()
    {
        const string csvContent = "PartitionKey,RowKey,value,value@type\r\np1,r1,hello,String\r\n,,,\r\n,,emptyKeys,String\r\n,,,\r\n";
        using StringReader reader = new(csvContent);

        await _tableClient.ImportCSVAsync(reader);

        List<TableEntity> rows = await _tableClient.GetAllEntitiesAsync<TableEntity>();
        Assert.AreEqual(2, rows.Count);

        TableEntity regular = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r1")).Value;
        Assert.AreEqual("hello", regular.GetString("value"));

        TableEntity emptyKeys = (await _tableClient.GetEntityAsync<TableEntity>(string.Empty, string.Empty)).Value;
        Assert.AreEqual("emptyKeys", emptyKeys.GetString("value"));
    }

    [TestMethod]
    public async Task TestImportDuplicateRowKeySplitsBatch()
    {
        const string csvContent = "PartitionKey,RowKey,value,value@type\r\np1,r1,1,Int32\r\np1,r2,2,Int32\r\np1,r1,3,Int32\r\n";
        using StringReader reader = new(csvContent);

        await _tableClient.ImportCSVAsync(reader, new CsvImportOptions { TransactionActionType = TableTransactionActionType.UpsertReplace });

        TableEntity row1 = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r1")).Value;
        TableEntity row2 = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r2")).Value;
        Assert.AreEqual(3, row1.GetInt32("value"));
        Assert.AreEqual(2, row2.GetInt32("value"));
    }

    [TestMethod]
    public async Task TestImportEmptyPartitionKeyAndRowKey()
    {
        const string csvContent = "PartitionKey,RowKey,value,value@type\r\n,,hello,String\r\n";
        using StringReader reader = new(csvContent);

        await _tableClient.ImportCSVAsync(reader);

        TableEntity entity = (await _tableClient.GetEntityAsync<TableEntity>(string.Empty, string.Empty)).Value;
        Assert.AreEqual(string.Empty, entity.PartitionKey);
        Assert.AreEqual(string.Empty, entity.RowKey);
        Assert.AreEqual("hello", entity.GetString("value"));
    }

    [TestMethod]
    public async Task TestImportEmptyCsvStreamDoesNotThrow()
    {
        using StringReader reader = new(string.Empty);
        await _tableClient.ImportCSVAsync(reader);

        List<TableEntity> rows = await _tableClient.GetAllEntitiesAsync<TableEntity>();
        Assert.AreEqual(0, rows.Count);
    }

    [TestMethod]
    public async Task TestImportIgnoreTimestampsOption()
    {
        const string csvContent = "PartitionKey,RowKey,Timestamp,value,value@type\r\np1,r1,not-a-timestamp,ok,String\r\n";
        using StringReader reader = new(csvContent);

        await _tableClient.ImportCSVAsync(reader, new CsvImportOptions { IgnoreTimestamps = true });

        TableEntity entity = (await _tableClient.GetEntityAsync<TableEntity>("p1", "r1")).Value;
        Assert.AreEqual("ok", entity.GetString("value"));
    }

    [TestMethod]
    public async Task TestCsvOptionsValidation()
    {
        await Assert.ThrowsExceptionAsync<ArgumentNullException>(() => _tableClient.ExportCSVAsync(TextWriter.Null, (CsvExportOptions)null!));
        await Assert.ThrowsExceptionAsync<ArgumentException>(() => _tableClient.ExportCSVAsync(TextWriter.Null, new CsvExportOptions { Delimiter = "" }));
        await Assert.ThrowsExceptionAsync<ArgumentOutOfRangeException>(() => _tableClient.ExportCSVAsync(TextWriter.Null, new CsvExportOptions { TypeAnnotations = (CsvTypeAnnotations)999 }));

        await Assert.ThrowsExceptionAsync<ArgumentNullException>(() => _tableClient.ImportCSVAsync(TextReader.Null, (CsvImportOptions)null!));
        await Assert.ThrowsExceptionAsync<ArgumentException>(() => _tableClient.ImportCSVAsync(TextReader.Null, new CsvImportOptions { Delimiter = "" }));
        await Assert.ThrowsExceptionAsync<ArgumentOutOfRangeException>(() => _tableClient.ImportCSVAsync(TextReader.Null, new CsvImportOptions { TransactionActionType = TableTransactionActionType.Delete }));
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

    private sealed class MutatingStringWriter(Action mutation) : StringWriter
    {
        private Action? _mutation = mutation;

        public override void Write(char value)
        {
            Mutate();
            base.Write(value);
        }

        public override void Write(string? value)
        {
            Mutate();
            base.Write(value);
        }

        public override void Write(char[] buffer, int index, int count)
        {
            Mutate();
            base.Write(buffer, index, count);
        }

        public override void Write(ReadOnlySpan<char> buffer)
        {
            Mutate();
            base.Write(buffer);
        }

        private void Mutate()
        {
            Action? mutation = Interlocked.Exchange(ref _mutation, null);
            mutation?.Invoke();
        }
    }

    private sealed class TestLogger : ILogger
    {
        public List<(LogLevel Level, string Message)> Entries { get; } = [];
        private static readonly IDisposable Scope = new NoopDisposable();

        IDisposable ILogger.BeginScope<TState>(TState state) => Scope;

        bool ILogger.IsEnabled(LogLevel logLevel) => true;

        void ILogger.Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            Entries.Add((logLevel, formatter(state, exception)));
        }
    }

    private sealed class NoopDisposable : IDisposable
    {
        public void Dispose()
        {
        }
    }

    [TestCleanup]
    public void Cleanup()
    {
        if (_tableClient is null)
            return;

        _tableClient.Delete();
    }
}