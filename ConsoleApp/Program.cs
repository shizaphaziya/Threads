using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

// Настройка кодировки для корректного отображения кириллицы в консоли
Encoding.RegisterProvider(CodePagesEncodingProvider.Instance);

var cts = new CancellationTokenSource();
var sw = Stopwatch.StartNew();
var logs = new ConcurrentQueue<object>();
var exitCodes = new ConcurrentBag<(int Pid, int Code)>();
int started = 0, success = 0, killed = 0;

// Перехват Ctrl+C для мягкой остановки
Console.CancelKeyPress += (_, e) => {
    e.Cancel = true;
    Console.WriteLine("\n[Оркестратор] Остановка по сигналу...");
    cts.Cancel();
};

var commands = new[] {
    "ping 127.0.0.1 -n 4",
    "timeout 5",
    "cmd /c exit 0",
    "powershell Start-Sleep 10"
};

await Task.WhenAll(commands.Select(async cmd => {
    Interlocked.Increment(ref started);
    var parts = cmd.Split(' ', 2);
    
    using var proc = new Process {
        StartInfo = new(parts[0], parts.Length > 1 ? parts[1] : "") {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            StandardOutputEncoding = Encoding.GetEncoding(866)
        }
    };

    if (!proc.Start()) return;
    int pid = proc.Id;

    // Фоновое чтение потоков в отдельных Thread
    void Read(System.IO.StreamReader reader, string streamType) {
        while (!reader.EndOfStream && !cts.IsCancellationRequested) {
            var line = reader.ReadLine();
            if (line != null) logs.Enqueue(new { pid, tid = Environment.CurrentManagedThreadId, ts = DateTime.Now, streamType, line });
        }
    }

    var threads = new[] {
        new Thread(() => Read(proc.StandardOutput, "OUT")),
        new Thread(() => Read(proc.StandardError, "ERR"))
    };
    foreach (var t in threads) t.Start();

    // Ожидание завершения или таймаута
    bool exited = await Task.Run(() => proc.WaitForExit(3000));

    if (!exited) {
        Interlocked.Increment(ref killed);
        proc.CloseMainWindow();
        if (!proc.WaitForExit(1000)) proc.Kill(true);
    } else {
        if (proc.ExitCode == 0) Interlocked.Increment(ref success);
    }

    exitCodes.Add((pid, proc.ExitCode));
    foreach (var t in threads) t.Join(500);
    Console.WriteLine($"[PID {pid}] Завершен с кодом {proc.ExitCode}");
}));

// Итоговый отчет
Console.WriteLine("\n" + new string('=', 30));
Console.WriteLine($"ИТОГО: {started} запущено, {success} успешно, {killed} убито.");
Console.WriteLine($"Всего логов: {logs.Count}. Время: {sw.Elapsed.TotalSeconds:F2}с.");
Console.WriteLine("Коды выхода:");
foreach (var item in exitCodes.OrderBy(x => x.Pid)) {
    Console.WriteLine($"  PID {item.Pid}: {item.Code}");
}
Console.WriteLine(new string('=', 30));