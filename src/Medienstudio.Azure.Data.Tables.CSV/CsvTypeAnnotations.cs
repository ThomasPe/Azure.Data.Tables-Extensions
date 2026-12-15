namespace Medienstudio.Azure.Data.Tables.CSV;

/// <summary>
/// Controls how <c>@type</c> columns and values are written during CSV export.
/// </summary>
public enum CsvTypeAnnotations
{
    /// <summary>
    /// Export <c>@type</c> columns and populate the type annotation on every entity row that contains the property.
    /// </summary>
    All = 0,

    /// <summary>
    /// Export <c>@type</c> columns and populate the type annotation on the first entity row only, matching Azure Storage Explorer's default export behavior.
    /// </summary>
    First = 1,

    /// <summary>
    /// Do not export <c>@type</c> columns.
    /// </summary>
    None = 2
}
