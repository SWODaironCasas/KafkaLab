namespace KafkaConsumer.Infrastructure.Messaging;

/// <summary>
/// Configuración de consumo Kafka por tópico.
/// Se registra una instancia por cada worker en el contenedor de DI.
/// </summary>
public sealed class QueueOptions
{
    /// <summary>
    /// Dirección de uno o más brokers Kafka.
    /// Formato típico: "host:puerto" o "host1:puerto,host2:puerto".
    /// </summary>
    public string BootstrapServers { get; set; } = "localhost:9092";

    /// <summary>
    /// Nombre del tópico que el worker va a consumir.
    /// Debe existir en Kafka o tener auto-creación habilitada.
    /// </summary>
    public string TopicName { get; set; } = string.Empty;

    /// <summary>
    /// Identificador del grupo de consumidores.
    /// Kafka reparte particiones entre consumidores del mismo GroupId.
    /// </summary>
    public string GroupId { get; set; } = "kafka-consumer-group";

    /// <summary>
    /// Tamaño de lote para commit manual.
    /// En este demo se mantiene en 1 (commit por mensaje exitoso).
    /// </summary>
    public int CommitBatchSize { get; set; } = 1;
}
