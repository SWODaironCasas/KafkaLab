using KafkaConsumer.Application.Interfaces;
using KafkaConsumer.Domain.Entities;
using KafkaConsumer.Domain.Interfaces;

namespace KafkaConsumer.Application.Handlers;

/// <summary>
/// Caso de uso: procesar un Registro recibido de la cola.
///
/// Flujo:
///   1. Llama al servicio REST principal.
///   2. Si falla REST  → intenta registrar el error en SOAP.
///   3. Si falla SOAP  → escribe el error en el archivo de log.
///   4. Retorna true (ACK) solo si REST tuvo éxito; false (NACK→retry) en caso contrario.
/// </summary>
public sealed class RegistroHandler : IMessageHandler<Registro>
{
    private readonly IRestService    _restService;
    private readonly ISoapLogService _soapLogService;
    private readonly IErrorLogger    _errorLogger;

    public RegistroHandler(
        IRestService    restService,
        ISoapLogService soapLogService,
        IErrorLogger    errorLogger)
    {
        _restService    = restService;
        _soapLogService = soapLogService;
        _errorLogger    = errorLogger;
    }

    public async Task<bool> HandleAsync(Registro registro, CancellationToken cancellationToken)
    {
        var origen = $"cola_principal|Id={registro.Id}";

        try
        {
            await _restService.EnviarAsync(registro, cancellationToken);
            return true; // ACK
        }
        catch (Exception exRest)
        {
            Console.WriteLine($"[HANDLER][FALLO-REST] Id={registro.Id} → {exRest.Message}");

            await RegistrarErrorConFallbackAsync(origen, exRest.Message, exRest, cancellationToken);

            return false; // NACK → DLX → retry en 1h
        }
    }

    private async Task RegistrarErrorConFallbackAsync(
        string origen, string mensaje, Exception excepcion, CancellationToken cancellationToken)
    {
        try
        {
            await _soapLogService.RegistrarErrorAsync(origen, mensaje, excepcion, cancellationToken);
        }
        catch (Exception exSoap)
        {
            Console.WriteLine($"[HANDLER][FALLO-SOAP] → {exSoap.Message}");
            await _errorLogger.LogErrorAsync(origen, mensaje, excepcion);
        }
    }
}
