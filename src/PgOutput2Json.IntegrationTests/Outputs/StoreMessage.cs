namespace PgOutput2Json.IntegrationTests.Outputs
{
    internal static class StoreMessage
    {
        /// <summary>
        /// A change of the main stream at a position, in the compact write mode the stores use.
        /// </summary>
        public static JsonMessage Create(ulong txFinalLsn, ulong messageNo, uint epoch = 0, uint timeline = 0, int id = 1)
        {
            var message = new JsonMessage { TxFinalLsn = txFinalLsn, MessageNo = messageNo, Epoch = epoch, Timeline = timeline };

            message.TableName = "public.os_position";
            message.SchemaName = "public";
            message.RelationName = "os_position";
            message.Json.Append($"{{\"c\":\"I\",\"w\":{txFinalLsn},\"n\":{messageNo},\"e\":{epoch},\"tl\":{timeline},\"s\":[\"public.os_position\",[\"id\",1,23]],\"r\":[{id}]}}");

            return message;
        }
    }
}
