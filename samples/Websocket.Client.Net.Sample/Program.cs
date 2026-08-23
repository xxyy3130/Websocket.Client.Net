using Websocket.Client.Net;

if (args.Length == 0)
{
    Console.WriteLine("Usage: dotnet run --project samples/Websocket.Client.Net.Sample -- ws://localhost:8080/ws");
    return;
}

await using var ws = new WebSocketClient(args[0], new WebSocketClientOptions
{
    AutoReconnect = true,
    MaxReconnectAttempts = 10,
    ReconnectDelay = TimeSpan.FromSeconds(1)
});

ws.SetHeader("X-Client", "Websocket.Client.Net.Sample");
ws.SetCookie("session", "replace-me");

ws.OnOpen += (_, e) =>
    Console.WriteLine(e.IsReconnect ? "Reconnected" : "Connected");

ws.OnMessage += (_, e) =>
    Console.WriteLine(e.IsText ? $"Text received: {e.Text}" : $"Binary received: {e.Data.Length} bytes");

ws.OnError += (_, e) =>
    Console.WriteLine($"{e.Operation} error: {e.Message}; will reconnect: {e.WillReconnect}");

ws.OnClose += (_, e) =>
    Console.WriteLine($"Connection closed: {e.Code}, {e.Reason}; will reconnect: {e.WillReconnect}");

ws.OnReconnecting += (_, e) =>
    Console.WriteLine($"Reconnect attempt {e.Attempt} starts in {e.Delay.TotalMilliseconds:N0} ms");

using var shutdown = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    shutdown.Cancel();
};

await ws.ConnectAsync(shutdown.Token);
await ws.SendAsync("hello from Websocket.Client.Net", shutdown.Token);

try
{
    await Task.Delay(Timeout.InfiniteTimeSpan, shutdown.Token);
}
catch (OperationCanceledException)
{
}

await ws.DisconnectAsync(reason: "sample stopped");
