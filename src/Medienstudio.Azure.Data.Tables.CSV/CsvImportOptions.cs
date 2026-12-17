using Azure.Data.Tables;

namespace Medienstudio.Azure.Data.Tables.CSV;

/// <summary>
/// Configures how CSV data is parsed and written to Azure Table Storage.
/// </summary>
public sealed class CsvImportOptions
{
    /// <summary>
    /// Gets the default CSV import options.
    /// </summary>
    internal static CsvImportOptions Default { get; } = new();

    /// <summary>
    /// Gets or sets the column delimiter used in the input CSV. Defaults to <c>","</c>.
    /// </summary>
    public string Delimiter { get; set; } = ",";

    /// <summary>
    /// Gets or sets the Azure Table transaction action used for imported entities. Defaults to <see cref="TableTransactionActionType.Add"/>.
    /// </summary>
    public TableTransactionActionType TransactionActionType { get; set; } = TableTransactionActionType.Add;

    /// <summary>
    /// Gets or sets a value indicating whether unannotated property values should have their EDM type inferred per cell
    /// (<c>Boolean</c>, hyphenated <c>Guid</c>, ISO-8601 <c>DateTime</c> at or after <c>1601-01-01T00:00:00Z</c>,
    /// lossless <c>Int32</c>/<c>Int64</c>, <c>Double</c>, or <c>String</c>).
    /// Explicit <c>@type</c>/<c>@odata.type</c> annotations and types carried forward from earlier annotated rows always take precedence.
    /// Because inference runs per cell while streaming, an unannotated column with mixed formats (for example <c>3</c> and <c>2.5</c>)
    /// can produce mixed EDM types; use <c>@type</c> annotations when consistent column types are required.
    /// Defaults to <see langword="false"/>.
    /// </summary>
    public bool InferTypes { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether leading and trailing whitespace around unquoted CSV fields should be trimmed.
    /// Defaults to <see langword="false"/>.
    /// </summary>
    public bool TrimFields { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether the <c>Timestamp</c> column should be ignored during import, matching Azure Storage Explorer behavior.
    /// Defaults to <see langword="false"/>.
    /// </summary>
    public bool IgnoreTimestamps { get; set; }

    internal void Validate()
    {
        if (string.IsNullOrEmpty(Delimiter))
        {
            throw new ArgumentException("Delimiter cannot be null or empty.", nameof(Delimiter));
        }

        if (TransactionActionType is not (TableTransactionActionType.Add
            or TableTransactionActionType.UpsertMerge
            or TableTransactionActionType.UpsertReplace
            or TableTransactionActionType.UpdateMerge
            or TableTransactionActionType.UpdateReplace))
        {
            throw new ArgumentOutOfRangeException(nameof(TransactionActionType), TransactionActionType, "The specified transaction action type is not supported for CSV import.");
        }
    }
}
