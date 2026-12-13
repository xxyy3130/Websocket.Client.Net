using System.Buffers;
using System.Diagnostics;
using System.Net.WebSockets;
using Websocket.Client.Net;

internal static class LoopbackBenchmark
{
    private const int MessageSize = 1024;
    private const int Iterations = 10_000;
    private const int Rounds = 7;

    public static async Task RunAsync(Uri baseUri)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        await using var client = new WebSocketClient(new Uri(baseUri, "/benchmark"),
            new WebSocketClientOptions { AutoReconnect = false });
        var payload = new byte[MessageSize];
        new Random(42).NextBytes(payload);
        var remaining = 0;
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        client.OnError += (_, e) => done.TrySetException(e.Exception);
        client.MessageReceivedAsync = (_, data, type, _) =>
        {
            if (type != WebSocketMessageType.Binary || !data.Span.SequenceEqual(payload))
                done.TrySetException(new InvalidDataException("Echo payload mismatch."));
            if (Interlocked.Decrement(ref remaining) == 0)
                done.TrySetResult();
            return ValueTask.CompletedTask;
        };
        await client.ConnectAsync(token);
        Console.WriteLine($".NET {Environment.Version}, {MessageSize} bytes, {Iterations} echoes/round");
        var cases = new[] { 1, 2, 4, 8, 16 };
        var results = cases.ToDictionary(n => n, _ => new List<double>());
        // Both versions get at least two seconds for tiered compilation before measurement.
        var warmup = Stopwatch.StartNew();
        var round = 0;
        while (round <= Rounds)
        {
            foreach (var count in cases)
            {
                var segmentSize = MessageSize / count;
                var first = new BufferSegment(payload.AsMemory(0, segmentSize));
                var last = first;
                for (var i = 1; i < count; i++)
                    last = last.Append(payload.AsMemory(i * segmentSize, segmentSize));
                var message = new ReadOnlySequence<byte>(first, 0, last, segmentSize);
                var iterations = round == 0 ? 2_000 : Iterations;
                done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                Volatile.Write(ref remaining, iterations);
                var start = Stopwatch.GetTimestamp();
                for (var i = 0; i < iterations; i++)
                    await client.SendAsync(message, cancellationToken: token);
                await done.Task.WaitAsync(token);
                var rate = iterations / Stopwatch.GetElapsedTime(start).TotalSeconds;
                if (round != 0)
                    results[count].Add(rate);
            }
            Array.Reverse(cases);
            if (warmup.Elapsed >= TimeSpan.FromSeconds(2))
                round++;
        }
        await client.DisconnectAsync(cancellationToken: token);
        foreach (var (count, rates) in results)
            Console.WriteLine($"{count} segments: {rates.Order().ElementAt(Rounds / 2):F0} msg/s median [{string.Join(", ", rates.Select(rate => Math.Round(rate)))}]");
    }

    public static async Task EchoAsync(WebSocket socket, CancellationToken token)
    {
        var buffer = new byte[MessageSize];
        while (true)
        {
            var length = 0;
            ValueWebSocketReceiveResult result;
            do
            {
                result = await socket.ReceiveAsync(buffer.AsMemory(length), token);
                if (result.MessageType == WebSocketMessageType.Close)
                {
                    await socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, token);
                    return;
                }
                length += result.Count;
                if (length == MessageSize && !result.EndOfMessage)
                    throw new InvalidDataException("Unexpected benchmark message boundary.");
            } while (!result.EndOfMessage);
            await socket.SendAsync(buffer.AsMemory(0, length), result.MessageType, true, token);
        }
    }
}
