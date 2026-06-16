using KafkaConsumer.Application.Interfaces;
using Microsoft.Extensions.Logging;

namespace KafkaConsumer.Infrastructure.Soap;

/// <summary>
/// Implementación simulada del servicio SOAP de registro de errores.
/// En producción reemplazar por la llamada al endpoint SOAP real
/// (HttpClient + envelope XML / proxy generado por svcutil).
/// </summary>
public sealed class SoapLogService : ISoapLogService
{
    private readonly ILogger<SoapLogService> _logger;
    private readonly Random _random = new();

    public SoapLogService(ILogger<SoapLogService> logger)
    {
        _logger = logger;
    }

    public Task RegistrarErrorAsync(
        string origen, string mensaje, Exception excepcion,
        CancellationToken cancellationToken = default)
    {
        // Simula un 30% de probabilidad de fallo para ejercitar el fallback a archivo.
        if (_random.NextDouble() < 0.3)
        {
            _logger.LogWarning("[SOAP] Fallo simulado al registrar error de origen={Origen}", origen);
            throw new InvalidOperationException("El servicio SOAP no respondió (simulado).");
        }

        _logger.LogInformation("[SOAP] Error registrado → Origen={Origen} | {Mensaje}", origen, mensaje);
        return Task.CompletedTask;
    }
}
