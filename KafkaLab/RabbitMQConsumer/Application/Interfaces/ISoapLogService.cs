namespace KafkaConsumer.Application.Interfaces;

/// <summary>
/// Contrato del servicio SOAP para registrar errores de procesamiento.
/// </summary>
public interface ISoapLogService
{
    Task RegistrarErrorAsync(string origen, string mensaje, Exception excepcion, CancellationToken cancellationToken = default);
}
