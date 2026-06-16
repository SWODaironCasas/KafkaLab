namespace KafkaConsumer.Domain.Entities;

public sealed class Registro
{
    public int      Id         { get; init; }
    public string   Nombre     { get; init; } = string.Empty;
    public string   Documento  { get; init; } = string.Empty;
    public DateTime FechaEnvio { get; init; }
}
