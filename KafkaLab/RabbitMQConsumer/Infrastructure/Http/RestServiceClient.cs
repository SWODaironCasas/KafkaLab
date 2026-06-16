using KafkaConsumer.Application.Interfaces;
using KafkaConsumer.Domain.Entities;
using Microsoft.Extensions.Logging;

namespace KafkaConsumer.Infrastructure.Http;

/// <summary>
/// Implementación simulada del servicio REST principal.
/// En producción reemplazar el cuerpo por llamadas reales con HttpClient.
/// </summary>
public sealed class RestServiceClient : IRestService
{
    private readonly ILogger<RestServiceClient> _logger;
    private readonly Random _random = new();

    public RestServiceClient(ILogger<RestServiceClient> logger)
    {
        _logger = logger;
    }

    public Task EnviarAsync(Registro registro, CancellationToken cancellationToken = default)
    {
        // Simula un 40% de probabilidad de fallo para ejercitar el flujo de retry.
        if (_random.NextDouble() < 0.4)
        {
            _logger.LogWarning("[REST] Fallo simulado para Id={Id}", registro.Id);
            throw new HttpRequestException("503 Service Unavailable (simulado).");
        }

        _logger.LogInformation("[REST] Id={Id} | Nombre={Nombre} → enviado OK.", registro.Id, registro.Nombre);
        return Task.CompletedTask;
    }
}
