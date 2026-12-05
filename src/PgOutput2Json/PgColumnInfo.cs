namespace PgOutput2Json
{
    internal class PgColumnInfo
    {
        public required string ColumnName { get; set; }
        public bool IsKey { get; set; }
        public bool IsPartitionKey { get; set; }
        public uint DataTypeId { get; set; }
        public int TypeModifier { get; set; }
        public string? TypeName { get; set; }

        /// <summary>
        /// The column has a validated NOT NULL constraint, as of the copy's snapshot (only the copy knows it: pgoutput
        /// does not send it).
        /// </summary>
        public bool IsNotNull { get; set; }
    }
}
