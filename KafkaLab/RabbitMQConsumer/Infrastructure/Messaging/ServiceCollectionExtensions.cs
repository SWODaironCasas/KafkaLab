using KafkaConsumer.Domain.Interfaces; // Contrato del handler de mensajes
using Microsoft.Extensions.DependencyInjection; // Extensiones de registro DI

namespace KafkaConsumer.Infrastructure.Messaging;

/// <summary>
/// Extensiones de DI para registrar workers Kafka de forma fluida.
/// </summary>
public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registra un <see cref="KafkaTopicWorker{TMessage}"/> junto con su
    /// <see cref="IMessageHandler{TMessage}"/> para el tópico indicado.
    /// </summary>
    public static IServiceCollection AddQueueWorker<TMessage, THandler>(
        this IServiceCollection services,
        Action<QueueOptions> configure)
        where TMessage : class
        where THandler : class, IMessageHandler<TMessage>
    {
        // 1) Crea opciones por defecto para este worker.
        var options = new QueueOptions();
        // 2) Aplica configuración enviada desde Program.cs.
        configure(options);

        // 3) Registra el handler de negocio como Scoped (instancia por scope de mensaje).
        services.AddScoped<IMessageHandler<TMessage>, THandler>();

        // 4) Registra el worker Kafka como Singleton (una instancia por host).
        services.AddSingleton<KafkaTopicWorker<TMessage>>(sp =>
        {
            // 4.1) Obtiene fábrica de scopes para resolver servicios Scoped dentro del worker.
            var scopeFactory = sp.GetRequiredService<IServiceScopeFactory>();
            // 4.2) Obtiene logger tipado para el worker.
            var logger = sp.GetRequiredService<Microsoft.Extensions.Logging.ILogger<KafkaTopicWorker<TMessage>>>();
            // 4.3) Construye el worker con opciones + dependencias.
            return new KafkaTopicWorker<TMessage>(options, scopeFactory, logger);
        });

        // 5) Expone el worker como HostedService para que el Host lo ejecute automáticamente.
        services.AddHostedService(sp => sp.GetRequiredService<KafkaTopicWorker<TMessage>>());

        // 6) Retorna colección para permitir encadenamiento fluido.
        return services;
    }
}
