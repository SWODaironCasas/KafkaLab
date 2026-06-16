namespace KafkaConsumer.Domain.Interfaces;

/// <summary>
/// Contrato que debe implementar cualquier handler de mensajes de una cola.
/// El worker genérico llama a este método por cada mensaje recibido.
/// Retorna true  → ACK  (mensaje procesado, se descarta de la cola).
/// Retorna false → NACK (mensaje fallido, pasa al DLX para retry).
/// </summary>
public interface IMessageHandler<T>
{
    Task<bool> HandleAsync(T message, CancellationToken cancellationToken);
}
