using KafkaConsumer.Domain.Interfaces;
using Microsoft.Extensions.Logging;

namespace KafkaConsumer.Infrastructure.Logging;

/// <summary>
/// Logger de último recurso: escribe entradas en un archivo plano
/// cuando el servicio SOAP tampoco está disponible.
/// </summary>
public sealed class FileLogger : IErrorLogger
{
    private readonly string _filePath;
    private readonly ILogger<FileLogger> _logger;
    private static readonly SemaphoreSlim _lock = new(1, 1);

    public FileLogger(string filePath, ILogger<FileLogger> logger)
    {
        _filePath = filePath;
        _logger   = logger;

        var dir = Path.GetDirectoryName(filePath);
        if (!string.IsNullOrEmpty(dir))
            Directory.CreateDirectory(dir);
    }

    public async Task LogErrorAsync(string origen, string mensaje, Exception excepcion)
    {
        var linea = $"[{DateTime.Now:yyyy-MM-dd HH:mm:ss}] [ERROR] " +
                    $"Origen={origen} | {mensaje} | " +
                    $"{excepcion.GetType().Name}: {excepcion.Message}";

        await _lock.WaitAsync();
        try
        {
            await File.AppendAllTextAsync(_filePath, linea + Environment.NewLine);
            _logger.LogWarning("[FILE-LOG] Error escrito en {Path}", _filePath);
        }
        finally
        {
            _lock.Release();
        }
    }
}
