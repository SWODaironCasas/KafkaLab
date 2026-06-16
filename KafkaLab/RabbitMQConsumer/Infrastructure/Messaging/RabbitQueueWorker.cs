using Confluent.Kafka; // Cliente consumidor Kafka
using KafkaConsumer.Domain.Interfaces; // Contrato de handlers de mensaje
using Microsoft.Extensions.DependencyInjection; // Scope por mensaje
using Microsoft.Extensions.Hosting; // BackgroundService
using Microsoft.Extensions.Logging; // Logging estructurado
using System.Text.Json; // Deserialización del payload

namespace KafkaConsumer.Infrastructure.Messaging;

/// <summary>
/// Worker genérico que consume mensajes desde un tópico Kafka
/// y despacha cada mensaje al <see cref="IMessageHandler{T}"/> correspondiente.
/// </summary>
public sealed class KafkaTopicWorker<TMessage> : BackgroundService
    where TMessage : class
{
    // Opciones de conexión y suscripción (bootstrap/topic/group).
    private readonly QueueOptions _options;
    // Fábrica para crear scope DI por mensaje (correcto para servicios Scoped).
    private readonly IServiceScopeFactory _scopeFactory;
    // Logger tipado para trazabilidad del worker.
    private readonly ILogger<KafkaTopicWorker<TMessage>> _logger;

    public KafkaTopicWorker(
        QueueOptions options,
        IServiceScopeFactory scopeFactory,
        ILogger<KafkaTopicWorker<TMessage>> logger)
    {
        // Guarda opciones recibidas desde Program.cs / DI.
        _options = options;
        // Guarda factory de scopes para resolver handler por mensaje.
        _scopeFactory = scopeFactory;
        // Guarda logger para registrar eventos y errores.
        _logger = logger;
    }

    // Método principal del BackgroundService: se ejecuta al iniciar el host.
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // 1) Configuración del consumidor Kafka.
        var config = new ConsumerConfig
        {
            // Broker(s) de Kafka.
            BootstrapServers = _options.BootstrapServers,
            // Consumer group para balanceo y offsets.
            GroupId = _options.GroupId,
            // Si no hay offset previo, comienza desde el inicio del topic.
            AutoOffsetReset = AutoOffsetReset.Earliest,
            // Commit manual para confirmar solo cuando el handler termine OK.
            EnableAutoCommit = false
        };

        // 2) Construye consumidor tipado: Key ignorada, Value string (JSON).
        using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();
        // 3) Suscribe el consumidor al topic configurado.
        consumer.Subscribe(_options.TopicName);

        _logger.LogInformation("[{Topic}] Worker Kafka activo. Esperando mensajes...", _options.TopicName);

        // 4) Loop principal de consumo hasta que el host solicite cancelación.
        while (!stoppingToken.IsCancellationRequested)
        {
            ConsumeResult<Ignore, string>? consumeResult = null;

            try
            {
                // 4.1) Espera bloqueante del siguiente mensaje.
                consumeResult = consumer.Consume(stoppingToken);
            }
            catch (OperationCanceledException)
            {
                // 4.2) Cancelación normal al detener el servicio.
                break;
            }
            catch (Exception ex)
            {
                // 4.3) Error transitorio de consumo: se registra y reintenta.
                _logger.LogError(ex, "[{Topic}] Error consumiendo mensaje.", _options.TopicName);
                await Task.Delay(1000, stoppingToken);
                continue;
            }

            // 4.4) Si no hay payload válido, se ignora y continúa.
            if (consumeResult is null || string.IsNullOrWhiteSpace(consumeResult.Message.Value))
            {
                continue;
            }

            _logger.LogInformation(
                "[{Topic}] Mensaje recibido en {TopicPartitionOffset}",
                _options.TopicName,
                consumeResult.TopicPartitionOffset);

            // 4.5) Procesa el payload con el handler de negocio.
            var procesadoOk = await ProcesarMensajeAsync(consumeResult.Message.Value, stoppingToken);

            // 4.6) Si procesó correctamente, confirma offset (commit manual).
            if (procesadoOk)
            {
                consumer.Commit(consumeResult);
                _logger.LogInformation(
                    "[{Topic}] Commit OK en {TopicPartitionOffset}",
                    _options.TopicName,
                    consumeResult.TopicPartitionOffset);
            }
            else
            {
                _logger.LogWarning(
                    "[{Topic}] Procesamiento fallido, sin commit en {TopicPartitionOffset}",
                    _options.TopicName,
                    consumeResult.TopicPartitionOffset);
            }
            // Si falla no hay commit; el mensaje puede reprocesarse.
        }

        // 5) Cierre ordenado del consumidor.
        consumer.Close();
    }

    // Encapsula deserialización + invocación del handler.
    private async Task<bool> ProcesarMensajeAsync(string json, CancellationToken cancellationToken)
    {
        TMessage? mensaje;
        try
        {
            // 1) Convierte JSON al tipo de mensaje esperado.
            mensaje = JsonSerializer.Deserialize<TMessage>(json);
        }
        catch (JsonException ex)
        {
            // 2) Si el JSON es inválido se registra y se devuelve true para no bloquear el consumo.
            _logger.LogError("[{Topic}] JSON inválido, se omite mensaje: {Error}", _options.TopicName, ex.Message);
            return true;
        }

        // 3) Si deserializa a null, se omite como mensaje no utilizable.
        if (mensaje is null)
        {
            return true;
        }

        // 4) Crea scope DI para resolver dependencias Scoped del handler.
        await using var scope = _scopeFactory.CreateAsyncScope();
        var handler = scope.ServiceProvider.GetRequiredService<IMessageHandler<TMessage>>();

        try
        {
            // 5) Ejecuta lógica de negocio; true => commit, false => no commit.
            return await handler.HandleAsync(mensaje, cancellationToken);
        }
        catch (Exception ex)
        {
            // 6) Error inesperado del handler: se registra y se marca fallo.
            _logger.LogError(ex, "[{Topic}] Error inesperado en el handler.", _options.TopicName);
            return false;
        }
    }
}
