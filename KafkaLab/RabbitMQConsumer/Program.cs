using KafkaConsumer.Application.Handlers;      // Handler concreto que procesa mensajes Registro
using KafkaConsumer.Application.Interfaces;    // Contratos de servicios externos (REST/SOAP)
using KafkaConsumer.Domain.Entities;           // Entidades de dominio (Registro)
using KafkaConsumer.Domain.Interfaces;         // Contratos de dominio (logger/handler)
using KafkaConsumer.Infrastructure.Http;       // Implementación HTTP
using KafkaConsumer.Infrastructure.Logging;    // Implementación de logging a archivo
using KafkaConsumer.Infrastructure.Messaging;  // Worker Kafka + extensiones DI
using KafkaConsumer.Infrastructure.Soap;       // Implementación SOAP

// 1) Construye el Host del Worker Service con configuración por defecto.
await Host.CreateDefaultBuilder(args)
    // 2) Permite ejecutar el worker como servicio de Windows.
    .UseWindowsService()
    // 3) Permite ejecutar el worker como servicio systemd en Linux.
    .UseSystemd()
    // 4) Configura el pipeline de logging.
    .ConfigureLogging(logging =>
    {
        // Elimina proveedores por defecto para controlar salida de logs.
        logging.ClearProviders();
        // Agrega salida por consola (útil en desarrollo y contenedores).
        logging.AddConsole();
        // Nivel mínimo de logs: Information.
        logging.SetMinimumLevel(LogLevel.Information);
    })
    // 5) Registra dependencias en el contenedor de inyección de dependencias.
    .ConfigureServices((context, services) =>
    {
        // 5.1) Lee sección Kafka desde appsettings.json.
        var kafkaSection = context.Configuration.GetSection("Kafka");

        // 5.2) Obtiene BootstrapServers con valor por defecto si no existe en config.
        var bootstrapServers = kafkaSection["BootstrapServers"] ?? "localhost:9092";
        // 5.3) Obtiene nombre del topic con fallback.
        var topicName = kafkaSection["TopicName"] ?? "QueueAssistCard";
        // 5.4) Obtiene GroupId con fallback.
        var groupId = kafkaSection["GroupId"] ?? "assistcard-consumer";

        // 5.5) Registra servicio REST como Scoped (instancia por scope de procesamiento).
        services.AddScoped<IRestService>(_ =>
            new RestServiceClient(
                _.GetRequiredService<ILogger<RestServiceClient>>()));

        // 5.6) Registra servicio SOAP como Scoped.
        services.AddScoped<ISoapLogService>(_ =>
            new SoapLogService(
                _.GetRequiredService<ILogger<SoapLogService>>()));

        // 5.7) Registra logger de errores a archivo como Singleton (única instancia global).
        services.AddSingleton<IErrorLogger>(_ =>
            new FileLogger(
                // Ruta relativa para persistir errores de negocio o integración.
                filePath: Path.Combine("logs", "errores.log"),
                logger: _.GetRequiredService<ILogger<FileLogger>>()));

        // 5.8) Registra el worker Kafka para consumir mensajes Registro.
        services.AddQueueWorker<Registro, RegistroHandler>(o =>
        {
            // Broker o brokers Kafka (host:puerto).
            o.BootstrapServers = bootstrapServers;
            // Topic a suscribir.
            o.TopicName = topicName;
            // Consumer group para coordinación de consumidores.
            o.GroupId = groupId;
            // Demo: commit por mensaje exitoso.
            o.CommitBatchSize = 1;
        });
    })
    // 6) Construye el host con toda la configuración anterior.
    .Build()
    // 7) Ejecuta el worker de forma asíncrona hasta recibir señal de parada.
    .RunAsync();

