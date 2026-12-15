namespace Medienstudio.Azure.Data.Tables.CSV;

/// <summary>
/// Configures how Azure Table Storage entities are serialized to CSV.
/// </summary>
public sealed class CsvExportOptions
{
    /// <summary>
    /// Gets the default CSV export options.
    /// </summary>
    internal static CsvExportOptions Default { get; } = new();

    /// <summary>
    /// Gets or sets the column delimiter used in the exported CSV. Defaults to <c>","</c>.
    /// </summary>
    public string Delimiter { get; set; } = ",";

    /// <summary>
    /// Gets or sets how <c>@type</c> annotations are written. Defaults to <see cref="CsvTypeAnnotations.All"/>.
    /// </summary>
    public CsvTypeAnnotations TypeAnnotations { get; set; } = CsvTypeAnnotations.All;

    /// <summary>
    /// Gets or sets a value indicating whether the <c>PartitionKey</c> column is included in the export. Defaults to <see langword="true"/>.
    /// </summary>
    public bool IncludePartitionKeys { get; set; } = true;

    /// <summary>
    /// Gets or sets a value indicating whether the <c>RowKey</c> column is included in the export. Defaults to <see langword="true"/>.
    /// </summary>
    public bool IncludeRowKeys { get; set; } = true;

    /// <summary>
    /// Gets or sets a value indicating whether the <c>Timestamp</c> column is included in the export. Defaults to <see langword="true"/>.
    /// </summary>
    public bool IncludeTimestamps { get; set; } = true;

    internal void Validate()
    {
        if (string.IsNullOrEmpty(Delimiter))
        {
            throw new ArgumentException("Delimiter cannot be null or empty.", nameof(Delimiter));
        }

        if (!Enum.IsDefined(TypeAnnotations))
        {
            throw new ArgumentOutOfRangeException(nameof(TypeAnnotations), TypeAnnotations, "The specified CSV type annotation mode is not valid.");
        }
    }
}
