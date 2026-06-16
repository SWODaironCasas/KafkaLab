using KafkaConsumer.Domain.Entities;

namespace KafkaConsumer.Application.Interfaces;

/// <summary>
/// Contrato del servicio REST principal al que se envía cada registro.
/// </summary>
public interface IRestService
{
    Task EnviarAsync(Registro registro, CancellationToken cancellationToken = default);
}
