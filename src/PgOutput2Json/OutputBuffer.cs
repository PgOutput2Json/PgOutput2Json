namespace PgOutput2Json
{
    /// <summary>
    /// The limit of what an output that collects a batch before it writes it (ClickHouse, MongoDB, Event Hubs) holds
    /// in memory: it writes what it has once it holds the batch size in rows or this many bytes, and the rest when the
    /// batch is confirmed. Without it a batch would be held whole, which with ConfirmOnTransactionBoundary is the
    /// largest transaction, and with large values can be gigabytes. Writing early is safe: the batch is confirmed to
    /// PostgreSQL only after all of it is written, and a replay writes the same rows again.
    /// </summary>
    internal static class OutputBuffer
    {
        /// <summary>64 MB; settable for the tests.</summary>
        internal static long MaxBytes { get; set; } = 64L * 1024 * 1024;
    }
}
