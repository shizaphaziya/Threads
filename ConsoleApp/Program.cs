using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;

bool enableLocalLock = true;

Console.WriteLine($"=== Запуск терминала корпуса. ID Процесса: {Environment.ProcessId} ===");

using var printerMutex = new Mutex(false, @"Global\UniCampusPrinter");

var queue = new PrintJobQueue();
var threads = new List<Thread>();

for (int i = 1; i <= 10; i++)
{
    int studentId = i;
    var thread = new Thread(() =>
    {
        for (int j = 1; j <= 5; j++)
        {
            queue.SubmitJob($"Документ_Студента_{studentId}_Копия_{j}", enableLocalLock, printerMutex);
        }
    });
    threads.Add(thread);
}

foreach (var t in threads) t.Start();
foreach (var t in threads) t.Join();

Console.WriteLine("\n=== Все задачи процесса обработаны. Нажмите Enter для выхода ===");
Console.ReadLine();

public class PrintJobQueue
{
    private int _jobsCount = 8;
    private readonly object _lockObj = new();

    public void SubmitJob(string jobName, bool useLock, Mutex printerMutex)
    {
        Thread.Sleep(Random.Shared.Next(10, 50));

        if (useLock)
        {
            lock (_lockObj)
            {
                ExecuteJobSubmission(jobName, printerMutex);
            }
        }
        else
        {
            ExecuteJobSubmission(jobName, printerMutex);
        }
    }

    private void ExecuteJobSubmission(string jobName, Mutex printerMutex)
    {
        _jobsCount++;
        Console.WriteLine($"[{Thread.CurrentThread.ManagedThreadId}] Подготовлено: {jobName}. Всего: {_jobsCount}");

        printerMutex.WaitOne();
        try
        {
            Console.WriteLine($" [ПРОЦЕСС {Environment.ProcessId}] ПЕЧАТЬ: {jobName}");
            Thread.Sleep(200);
        }
        finally
        {
            printerMutex.ReleaseMutex();
        }
    }
}