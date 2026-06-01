using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;

public class JobDto
{
    public int Id { get; set; }
    public string Payload { get; set; } = string.Empty;
    public int Complexity { get; set; }
}

public class Program
{
    private const string DbConnectionString = "Data Source=pipeline.db";
    private static int _activeTasks = 0;
    private static int _peakConcurrency = 0;
    private static readonly object _metricsLock = new();

    public static async Task Main(string[] args)
    {
        Console.WriteLine("Начало работы конвейера...");

        InitializeDatabase();

        int maxConcurrency = 5;
        int jobCount = 100;

        var jobs = GenerateJobs(jobCount).ToList();

        using var cts = new CancellationTokenSource();

        using var semaphore = new SemaphoreSlim(maxConcurrency, maxConcurrency);

        // Запуск задачи сбора метрик
        var metricsTask = Task.Run(() => CollectMetricsAsync(cts.Token));

        var stopwatch = Stopwatch.StartNew();

        var tasks = jobs.Select(j => ProcessJobSafeAsync(j, semaphore, cts.Token)).ToList();

        // Task.WhenAll не должен падать при ошибке одного Task благодаря ProcessJobSafeAsync
        await Task.WhenAll(tasks);

        stopwatch.Stop();
        cts.Cancel(); // Останавливаем сбор метрик

        try
        {
            await metricsTask;
        }
        catch (OperationCanceledException) { }

        PrintReport(stopwatch.Elapsed.TotalSeconds, maxConcurrency);
    }

    private static void InitializeDatabase()
    {
        if (File.Exists("pipeline.db"))
        {
            File.Delete("pipeline.db");
        }

        using var connection = new SqliteConnection(DbConnectionString);
        connection.Open();

        var cmdJobs = connection.CreateCommand();
        cmdJobs.CommandText = @"
            CREATE TABLE Jobs (
             Id INTEGER PRIMARY KEY,
             Payload TEXT,
             Status TEXT,
             StartedAt TEXT,
             FinishedAt TEXT,
             Result TEXT,
             ErrorMessage TEXT
            );";
        cmdJobs.ExecuteNonQuery();

        var cmdMetrics = connection.CreateCommand();
        cmdMetrics.CommandText = @"
            CREATE TABLE Metrics (
             Timestamp TEXT PRIMARY KEY,
             ActiveTasks INTEGER,
             PeakConcurrency INTEGER
            );";
        cmdMetrics.ExecuteNonQuery();
    }

    private static IEnumerable<JobDto> GenerateJobs(int count)
    {
        var random = new Random();
        for (int i = 1; i <= count; i++)
        {
            yield return new JobDto
            {
                Id = i,
                Payload = $"Payload-{Guid.NewGuid()}",
                Complexity = random.Next(1, 11)
            };
        }
    }

    private static async Task ProcessJobSafeAsync(JobDto job, SemaphoreSlim semaphore, CancellationToken ct)
    {
        try
        {
            await semaphore.WaitAsync(ct);
            Interlocked.Increment(ref _activeTasks);
            lock (_metricsLock)
            {
                if (_activeTasks > _peakConcurrency)
                    _peakConcurrency = _activeTasks;
            }

            await ProcessJobAsync(job, ct);
        }
        catch (OperationCanceledException)
        {
            // Игнорируем отмену
        }
        catch (Exception)
        {
            // Изоляция исключений чтобы Task.WhenAll не выбросил AggregateException
        }
        finally
        {
            Interlocked.Decrement(ref _activeTasks);
            semaphore.Release();
        }
    }

    private static async Task ProcessJobAsync(JobDto job, CancellationToken ct)
    {
        using var connection = new SqliteConnection(DbConnectionString);
        await connection.OpenAsync(ct);

        try
        {
            var cmdStart = connection.CreateCommand();
            cmdStart.CommandText = "INSERT INTO Jobs (Id, Payload, Status, StartedAt) VALUES (@Id, @Payload, 'Running', @StartedAt) ON CONFLICT(Id) DO UPDATE SET Status='Running', StartedAt=@StartedAt";
            cmdStart.Parameters.AddWithValue("@Id", job.Id);
            cmdStart.Parameters.AddWithValue("@Payload", job.Payload);
            cmdStart.Parameters.AddWithValue("@StartedAt", DateTime.UtcNow.ToString("O"));
            await cmdStart.ExecuteNonQueryAsync(ct);

            // Имитация ошибки примерно в 10-15% задач
            if (Random.Shared.NextDouble() < 0.13)
            {
                throw new InvalidOperationException("Имитация случайной ошибки при обработке");
            }

            // 2. Симулирует работу
            await Task.Delay(job.Complexity * 100, ct);

            // 3. Выполняет «вычисления»
            var hash = SHA256.HashData(Encoding.UTF8.GetBytes(job.Payload));
            var result = Convert.ToHexString(hash);

            // 4. При успехе сохраняет Result
            var cmdSuccess = connection.CreateCommand();
            cmdSuccess.CommandText = "UPDATE Jobs SET Status='Success', FinishedAt=@FinishedAt, Result=@Result WHERE Id=@Id";
            cmdSuccess.Parameters.AddWithValue("@FinishedAt", DateTime.UtcNow.ToString("O"));
            cmdSuccess.Parameters.AddWithValue("@Result", result);
            cmdSuccess.Parameters.AddWithValue("@Id", job.Id);
            await cmdSuccess.ExecuteNonQueryAsync(ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // 4. При исключении сохраняет ErrorMessage
            var cmdError = connection.CreateCommand();
            cmdError.CommandText = "UPDATE Jobs SET Status='Failed', FinishedAt=@FinishedAt, ErrorMessage=@Error WHERE Id=@Id";
            cmdError.Parameters.AddWithValue("@FinishedAt", DateTime.UtcNow.ToString("O"));
            cmdError.Parameters.AddWithValue("@Error", ex.Message);
            cmdError.Parameters.AddWithValue("@Id", job.Id);
            await cmdError.ExecuteNonQueryAsync(ct);

            throw; // Пробрасываем выше для симуляции падения задачи
        }
    }

    private static async Task CollectMetricsAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(200, ct);

                int active, peak;
                lock (_metricsLock)
                {
                    active = _activeTasks;
                    peak = _peakConcurrency;
                }

                using var connection = new SqliteConnection(DbConnectionString);
                await connection.OpenAsync(ct);

                var cmd = connection.CreateCommand();
                cmd.CommandText = "INSERT INTO Metrics (Timestamp, ActiveTasks, PeakConcurrency) VALUES (@Ts, @Active, @Peak)";
                cmd.Parameters.AddWithValue("@Ts", DateTime.UtcNow.ToString("O"));
                cmd.Parameters.AddWithValue("@Active", active);
                cmd.Parameters.AddWithValue("@Peak", peak);
                await cmd.ExecuteNonQueryAsync(ct);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch
            {
                // Игнорируем ошибки базы данных при записи метрик
            }
        }
    }

    private static void PrintReport(double totalSeconds, int maxConcurrency)
    {
        using var connection = new SqliteConnection(DbConnectionString);
        connection.Open();

        var cmdSuccess = connection.CreateCommand();
        cmdSuccess.CommandText = "SELECT COUNT(*) FROM Jobs WHERE Status='Success'";
        long successCount = (long)cmdSuccess.ExecuteScalar()!;

        var cmdFailed = connection.CreateCommand();
        cmdFailed.CommandText = "SELECT COUNT(*) FROM Jobs WHERE Status='Failed'";
        long failedCount = (long)cmdFailed.ExecuteScalar()!;

        var cmdTotal = connection.CreateCommand();
        cmdTotal.CommandText = "SELECT COUNT(*) FROM Jobs";
        long totalCount = (long)cmdTotal.ExecuteScalar()!;

        int peakConcurrency;
        lock (_metricsLock)
        {
            peakConcurrency = _peakConcurrency;
        }

        Console.WriteLine($"Успешно: {successCount}");
        Console.WriteLine($"Ошибки: {failedCount}");

        var cmdAvg = connection.CreateCommand();
        cmdAvg.CommandText = @"
            SELECT AVG(
                (julianday(FinishedAt) - julianday(StartedAt)) * 86400.0
            )
            FROM Jobs
            WHERE FinishedAt IS NOT NULL AND StartedAt IS NOT NULL";

        var avgTimeObj = cmdAvg.ExecuteScalar();
        double avgTime = 0;
        if (avgTimeObj != DBNull.Value && avgTimeObj != null)
        {
            avgTime = Convert.ToDouble(avgTimeObj);
        }

        Console.WriteLine($"Среднее время обработки: {avgTime:F2}s");
        Console.WriteLine($"Пиковая параллельность: {peakConcurrency}/{maxConcurrency}");
        Console.WriteLine($"Записей в БД: {totalCount}");
    }
}