namespace KafkaConsumer.Domain.Interfaces;

/// <summary>
/// Contrato para el logger de errores de último recurso (archivo plano).
/// </summary>
public interface IErrorLogger
{
    Task LogErrorAsync(string origen, string mensaje, Exception excepcion);
}
