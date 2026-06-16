using Confluent.Kafka; // Cliente oficial de Kafka para .NET
using System.Text.Json; // Serialización JSON del payload

// 1) Dirección del broker Kafka local (puedes poner varios separados por coma).
const string BootstrapServers = "localhost:9092";
// 2) Nombre del topic donde se publican los eventos.
const string TopicName = "QueueAssistCard";

// 3) Configuración del productor Kafka.
var config = new ProducerConfig
{
    // Broker(s) destino.
    BootstrapServers = BootstrapServers,
    // Espera confirmación de todos los réplicas ISR (más seguro para demo).
    Acks = Acks.All
};

// 4) Construye el productor tipado: Key = Null, Value = string.
using var producer = new ProducerBuilder<Null, string>(config).Build();

Console.WriteLine("Producer Kafka iniciado. Presiona ENTER para enviar un mensaje, Q para salir.");

// 5) Contador simple para generar datos de ejemplo.
int contador = 1;

// 6) Bucle principal de publicación.
while (true)
{
    // Lee entrada del usuario: Enter envía, Q termina.
    //var tecla = Console.ReadLine();
    if (contador == 10)
    {
        // Sale del loop cuando el usuario escribe Q.
        break;
    }

    // 7) Crea un mensaje demo.
    var registro = new
    {
        Id = contador++,
        Nombre = $"Paciente Demo {contador}",
        Documento = $"CC{10000000 + contador}",
        FechaEnvio = DateTime.UtcNow
    };

    // 8) Serializa el objeto a JSON.
    var json = JsonSerializer.Serialize(registro);

    // 9) Publica el mensaje al topic y espera confirmación del broker.
    var result = await producer.ProduceAsync(
        TopicName,
        new Message<Null, string>
        {
            // Payload principal del evento.
            Value = json,
            // Header opcional para metadatos.
            Headers = new Headers
            {
                { "content-type", System.Text.Encoding.UTF8.GetBytes("application/json") }
            }
        });

    // 10) Muestra en consola dónde quedó almacenado (topic/partición/offset).
    Console.WriteLine($"[ENVIADO] Topic={result.TopicPartitionOffset} Payload={json}");
}

// 11) Fuerza el envío de mensajes pendientes antes de cerrar.
producer.Flush(TimeSpan.FromSeconds(5));
