using System.Buffers;
using System.Net;
using System.Net.WebSockets;
using System.Text;

namespace Websocket.Client.Net;

/// <summary>
/// A dependency-free .NET 8 and .NET 10 WebSocket client with event-based messages and automatic reconnect.
/// One receive and one send may run concurrently; concurrent sends are serialized internally.
/// Event occurrences are dispatched independently and may overlap or complete out of order.
/// </summary>
public sealed class WebSocketClient : IDisposable, IAsyncDisposable
{
    private static readonly ArrayPool<byte> BufferPool = ArrayPool<byte>.Shared;
    private const int MaxCoalescedBytes = 64 * 1024;

    private readonly Uri _uri;
    private readonly WebSocketClientOptions _options;
    private readonly Dictionary<string, string> _headers;
    private readonly Dictionary<string, Cookie> _cookies = new(StringComparer.Ordinal);
    private readonly string[] _subProtocols;
    private readonly object _sync = new();
    private readonly SemaphoreSlim _sendGate = new(1, 1);
    private readonly List<CancellationTokenSource> _retiredLifetimeSources = [];
    private readonly int _maxMessageSize;

    private ClientWebSocket? _socket;
    private CancellationTokenSource? _lifetimeCts;
    private Task? _lifecycleTask;
    private TaskCompletionSource _openSignal = NewSignal();
    private int _state = (int)WebSocketClientState.Disconnected;
    private volatile bool _manualStop;
    private WebSocketCloseStatus _requestedCloseStatus = WebSocketCloseStatus.NormalClosure;
    private string? _requestedCloseReason;
    private int _activeAsyncMessageHandlers;
    private int _disposed;
    private MessageHandlers? _messageHandlers;

    public WebSocketClient(string url, WebSocketClientOptions? options = null)
        : this(new Uri(url ?? throw new ArgumentNullException(nameof(url))), options)
    {
    }

    public WebSocketClient(Uri uri, WebSocketClientOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(uri);
        if (!uri.IsAbsoluteUri || (uri.Scheme != Uri.UriSchemeWs && uri.Scheme != Uri.UriSchemeWss))
            throw new ArgumentException("The URI must be absolute and use ws:// or wss://.", nameof(uri));
        if (!string.IsNullOrEmpty(uri.Fragment))
            throw new ArgumentException("WebSocket URIs cannot contain a fragment.", nameof(uri));

        _options = options ?? new WebSocketClientOptions();
        _options.Validate();
        _maxMessageSize = checked((int)_options.MaxMessageSize);
        _uri = uri;
        _headers = _options.Headers is null
            ? new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            : new Dictionary<string, string>(_options.Headers, StringComparer.OrdinalIgnoreCase);
        _subProtocols = _options.SubProtocols?.ToArray() ?? [];
    }

    public event EventHandler<OpenEventArgs>? OnOpen;

    public event EventHandler<MessageEventArgs>? OnMessage;

    public event EventHandler<ErrorEventArgs>? OnError;

    public event EventHandler<CloseEventArgs>? OnClose;

    public event EventHandler<ReconnectingEventArgs>? OnReconnecting;

    /// <summary>
    /// Optional concurrent zero-copy alternative to OnMessage. The memory is pooled and valid only
    /// until the returned ValueTask completes. Each message is dispatched independently, so callbacks
    /// may overlap and complete out of order. If OnMessage is also subscribed, its stable copy is still created.
    /// </summary>
    public AsyncMessageHandler? MessageReceivedAsync
    {
        get => Volatile.Read(ref _messageHandlers)?.Original;
        set => Volatile.Write(ref _messageHandlers, value is null ? null : new MessageHandlers(value));
    }

    public Uri Uri => _uri;

    public WebSocketClientState State => Volatile.Read(ref _disposed) != 0
        ? WebSocketClientState.Disposed
        : (WebSocketClientState)Volatile.Read(ref _state);

    public bool IsAlive =>
        State == WebSocketClientState.Open &&
        Volatile.Read(ref _socket)?.State == WebSocketState.Open;

    /// <summary>Adds or replaces a header for the next connection/reconnection handshake.</summary>
    public void SetHeader(string name, string value)
    {
        ThrowIfDisposed();
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(value);
        lock (_sync)
            _headers[name] = value;
    }

    public bool RemoveHeader(string name)
    {
        ThrowIfDisposed();
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        lock (_sync)
            return _headers.Remove(name);
    }

    /// <summary>Adds a cookie scoped to this WebSocket endpoint.</summary>
    public void SetCookie(string name, string value, string path = "/")
    {
        ThrowIfDisposed();
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(value);
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        lock (_sync)
            _cookies[name] = new Cookie(name, value, path);
    }

    public void SetCookie(Cookie cookie)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(cookie);
        lock (_sync)
            _cookies[cookie.Name] = cookie;
    }

    /// <summary>Connects or waits for an in-progress initial/reconnect attempt to succeed.</summary>
    public async Task ConnectAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        while (true)
        {
            Task? lifecycleToFinish = null;
            Task? openTask = null;
            lock (_sync)
            {
                ThrowIfDisposed();
                if (State == WebSocketClientState.Open && _socket?.State == WebSocketState.Open)
                    return;

                if (_lifecycleTask is null || _lifecycleTask.IsCompleted)
                {
                    _manualStop = false;
                    _requestedCloseStatus = WebSocketCloseStatus.NormalClosure;
                    _requestedCloseReason = null;
                    _openSignal = NewSignal();
                    _lifetimeCts = new CancellationTokenSource();
                    SetState(WebSocketClientState.Connecting);
                    _lifecycleTask = RunLifecycleAsync(_lifetimeCts.Token);
                }
                else if (_manualStop || State is WebSocketClientState.Disconnected or WebSocketClientState.Closing)
                {
                    // A previous manual/terminal shutdown is still unwinding. Waiting for it avoids
                    // overlapping physical sockets, then this method starts one fresh lifecycle.
                    lifecycleToFinish = _lifecycleTask;
                }
                else if (_openSignal.Task.IsCompleted)
                {
                    // The previous connection may have dropped before the lifecycle has observed it.
                    // Every concurrent caller now waits for the same next successful connection.
                    _openSignal = NewSignal();
                }

                openTask = _openSignal.Task;
            }

            if (lifecycleToFinish is not null)
            {
                await lifecycleToFinish.WaitAsync(cancellationToken).ConfigureAwait(false);
                continue;
            }

            await openTask.WaitAsync(cancellationToken).ConfigureAwait(false);
            return;
        }
    }

    /// <summary>Synchronous compatibility wrapper. Prefer ConnectAsync on server paths.</summary>
    public void Connect(CancellationToken cancellationToken = default) =>
        ConnectAsync(cancellationToken).GetAwaiter().GetResult();

    public ValueTask SendAsync(string text, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(text);
        return SendTextCoreAsync(text, cancellationToken);
    }

    public ValueTask SendAsync(
        ReadOnlyMemory<byte> data,
        WebSocketMessageType messageType = WebSocketMessageType.Binary,
        bool endOfMessage = true,
        CancellationToken cancellationToken = default)
    {
        ValidateMessageType(messageType);
        return SendCoreAsync(data, messageType, endOfMessage, cancellationToken);
    }

    /// <summary>Sends an array as one text or binary message.</summary>
    public ValueTask SendAsync(
        byte[] data,
        WebSocketMessageType messageType = WebSocketMessageType.Binary,
        bool endOfMessage = true,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(data);
        ValidateMessageType(messageType);
        return SendCoreAsync(data, messageType, endOfMessage, cancellationToken);
    }

    /// <summary>Sends an array segment as one text or binary message.</summary>
    public ValueTask SendAsync(
        ArraySegment<byte> data,
        WebSocketMessageType messageType = WebSocketMessageType.Binary,
        bool endOfMessage = true,
        CancellationToken cancellationToken = default)
    {
        ValidateMessageType(messageType);
        return SendCoreAsync(data.AsMemory(), messageType, endOfMessage, cancellationToken);
    }

    /// <summary>
    /// Sends all segments as one message while holding the send gate for the entire sequence,
    /// preventing fragments from being interleaved with concurrent messages.
    /// </summary>
    public ValueTask SendAsync(
        ReadOnlySequence<byte> data,
        WebSocketMessageType messageType = WebSocketMessageType.Binary,
        bool endOfMessage = true,
        CancellationToken cancellationToken = default)
    {
        ValidateMessageType(messageType);
        return data.IsSingleSegment
            ? SendCoreAsync(data.First, messageType, endOfMessage, cancellationToken)
            : SendSequenceCoreAsync(data, messageType, endOfMessage, cancellationToken);
    }

    public Task DisconnectAsync(
        WebSocketCloseStatus closeStatus = WebSocketCloseStatus.NormalClosure,
        string? reason = null,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ValidateCloseReason(reason);
        return StopCoreAsync(closeStatus, reason, cancellationToken);
    }

    /// <summary>Alias for DisconnectAsync.</summary>
    public Task CloseAsync(
        WebSocketCloseStatus closeStatus = WebSocketCloseStatus.NormalClosure,
        string? reason = null,
        CancellationToken cancellationToken = default) =>
        DisconnectAsync(closeStatus, reason, cancellationToken);

    /// <summary>Synchronous compatibility wrapper. Prefer DisconnectAsync on server paths.</summary>
    public void Close(WebSocketCloseStatus closeStatus = WebSocketCloseStatus.NormalClosure, string? reason = null) =>
        DisconnectAsync(closeStatus, reason).GetAwaiter().GetResult();

    /// <summary>Immediately terminates the current socket and suppresses automatic reconnect.</summary>
    public void Abort()
    {
        ThrowIfDisposed();
        ClientWebSocket? socket;
        CancellationTokenSource? lifetime;
        lock (_sync)
        {
            _manualStop = true;
            socket = _socket;
            lifetime = _lifetimeCts;
            if (State != WebSocketClientState.Disconnected)
                SetState(WebSocketClientState.Closing);
        }

        socket?.Abort();
        TryCancel(lifetime);
    }

    private async Task RunLifecycleAsync(CancellationToken lifetimeToken)
    {
        // Publish _lifecycleTask first, without posting back to a blocked synchronous Connect caller.
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);

        var reconnectAttempt = 0;
        Exception? reconnectCause = null;
        Exception? terminalError = null;

        try
        {
            while (!lifetimeToken.IsCancellationRequested)
            {
                if (reconnectAttempt > 0)
                {
                    var delay = _options.ReconnectDelay;
                    SetState(WebSocketClientState.Reconnecting);
                    RaiseReconnecting(reconnectAttempt, delay, reconnectCause);
                    await Task.Delay(delay, lifetimeToken).ConfigureAwait(false);
                }

                SetState(WebSocketClientState.Connecting);
                ClientWebSocket? socket = null;
                var opened = false;

                try
                {
                    socket = CreateSocket();
                    lock (_sync)
                    {
                        if (_manualStop || lifetimeToken.IsCancellationRequested)
                            break;
                        _socket = socket;
                    }

                    await ConnectSocketAsync(
                        socket,
                        lifetimeToken).ConfigureAwait(false);

                    var wasReconnect = reconnectAttempt > 0;
                    reconnectAttempt = 0;
                    reconnectCause = null;
                    lock (_sync)
                    {
                        if (_manualStop || lifetimeToken.IsCancellationRequested)
                            break;
                        opened = true;
                        SetState(WebSocketClientState.Open);
                        _openSignal.TrySetResult();
                    }
                    RaiseOpen(wasReconnect);

                    var closeInfo = await ReceiveLoopAsync(socket, lifetimeToken).ConfigureAwait(false);
                    var willReconnect = ShouldReconnect(closeInfo) && CanReconnect(1);
                    if (willReconnect)
                        PrepareReconnect();
                    else
                        SetState(WebSocketClientState.Disconnected);

                    RaiseClose(closeInfo.Code, closeInfo.Reason, closeInfo.WasClean, willReconnect);
                    if (!willReconnect)
                        break;

                    reconnectAttempt = 1;
                }
                catch (OperationCanceledException) when (lifetimeToken.IsCancellationRequested)
                {
                    if (opened)
                    {
                        SetState(WebSocketClientState.Disconnected);
                        RaiseClose(_requestedCloseStatus, _requestedCloseReason, wasClean: false, willReconnect: false);
                    }
                    break;
                }
                catch (Exception exception)
                {
                    var nextAttempt = opened ? 1 : reconnectAttempt + 1;
                    var willReconnect = CanReconnect(nextAttempt);
                    RaiseError(exception, opened ? "Receive" : "Connect", willReconnect);

                    if (opened)
                    {
                        if (willReconnect)
                            PrepareReconnect();
                        else
                            SetState(WebSocketClientState.Disconnected);
                        RaiseClose(null, exception.Message, wasClean: false, willReconnect);
                    }

                    if (!willReconnect)
                    {
                        terminalError = exception;
                        break;
                    }

                    reconnectCause = exception;
                    reconnectAttempt = nextAttempt;
                }
                finally
                {
                    if (socket is not null)
                    {
                        lock (_sync)
                        {
                            if (ReferenceEquals(_socket, socket))
                                _socket = null;
                        }
                        socket.Dispose();
                    }
                }
            }
        }
        catch (OperationCanceledException) when (lifetimeToken.IsCancellationRequested)
        {
            // Cancellation is the normal exit path for Abort and a timed-out close handshake.
        }
        finally
        {
            TaskCompletionSource terminalSignal;
            List<CancellationTokenSource>? sourcesToDispose = null;
            lock (_sync)
            {
                terminalSignal = _openSignal;
                _socket = null;
                _lifecycleTask = null;
                var lifetimeSource = _lifetimeCts;
                _lifetimeCts = null;
                if (lifetimeSource is not null)
                {
                    if (Volatile.Read(ref _activeAsyncMessageHandlers) == 0)
                    {
                        sourcesToDispose = [.. _retiredLifetimeSources, lifetimeSource];
                        _retiredLifetimeSources.Clear();
                    }
                    else
                    {
                        // A concurrent MessageReceivedAsync callback may still register with its token.
                        // Retain the source until every outstanding callback has completed.
                        _retiredLifetimeSources.Add(lifetimeSource);
                    }
                }
                SetState(WebSocketClientState.Disconnected);
            }

            // Complete the signal owned by this lifecycle. A concurrent ConnectAsync may already
            // have started a new lifecycle with a different signal after the lock was released.
            if (!terminalSignal.Task.IsCompleted)
            {
                if (terminalError is not null)
                    terminalSignal.TrySetException(terminalError);
                else
                    terminalSignal.TrySetCanceled(lifetimeToken);
            }

            if (sourcesToDispose is not null)
            {
                foreach (var source in sourcesToDispose)
                    source.Dispose();
            }
        }
    }

    private ClientWebSocket CreateSocket()
    {
        var socket = new ClientWebSocket();
        try
        {
            var native = socket.Options;
            native.KeepAliveInterval = _options.KeepAliveInterval;

            lock (_sync)
            {
                if (_options.Cookies is not null)
                    native.Cookies = _options.Cookies;
                foreach (var header in _headers)
                {
                    if (!header.Key.Equals("Cookie", StringComparison.OrdinalIgnoreCase))
                        native.SetRequestHeader(header.Key, header.Value);
                }

                var cookieHeader = BuildCookieHeader();
                if (_headers.TryGetValue("Cookie", out var explicitCookieHeader))
                    cookieHeader = string.IsNullOrEmpty(cookieHeader)
                        ? explicitCookieHeader
                        : $"{explicitCookieHeader}; {cookieHeader}";
                if (!string.IsNullOrEmpty(cookieHeader))
                    native.SetRequestHeader("Cookie", cookieHeader);
            }

            foreach (var protocol in _subProtocols)
                native.AddSubProtocol(protocol);

            if (_options.ServerCertificateValidationCallback is not null)
                native.RemoteCertificateValidationCallback = _options.ServerCertificateValidationCallback;

            _options.ConfigureNativeOptions?.Invoke(native);
            return socket;
        }
        catch
        {
            socket.Dispose();
            throw;
        }
    }

    private async Task ConnectSocketAsync(
        ClientWebSocket socket,
        CancellationToken lifetimeToken)
    {
        using var connectCts = CancellationTokenSource.CreateLinkedTokenSource(lifetimeToken);
        if (_options.ConnectTimeout != Timeout.InfiniteTimeSpan)
            connectCts.CancelAfter(_options.ConnectTimeout);

        try
        {
            await socket.ConnectAsync(_uri, connectCts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (
            !lifetimeToken.IsCancellationRequested &&
            connectCts.IsCancellationRequested)
        {
            throw new TimeoutException($"Connecting to {_uri} timed out after {_options.ConnectTimeout}.");
        }
    }

    private async Task<CloseInfo> ReceiveLoopAsync(ClientWebSocket socket, CancellationToken cancellationToken)
    {
        var receiveBuffer = BufferPool.Rent(_options.ReceiveBufferSize);
        var initialCapacity = receiveBuffer.Length;
        var length = 0;
        byte[]? limitProbe = null;

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                // Append directly into the pooled buffer instead of copying every fragment.
                if (length == receiveBuffer.Length && length < _maxMessageSize)
                {
                    var capacity = (int)Math.Min((long)length * 2, _maxMessageSize);
                    var larger = BufferPool.Rent(capacity);
                    receiveBuffer.AsSpan(0, length).CopyTo(larger);
                    BufferPool.Return(receiveBuffer);
                    receiveBuffer = larger;
                }

                // At the exact limit a final empty continuation is still valid.
                var destination = length == receiveBuffer.Length
                    ? (limitProbe ??= new byte[1]).AsMemory()
                    : receiveBuffer.AsMemory(length, Math.Min(receiveBuffer.Length - length, _options.ReceiveBufferSize));
                var result = await socket.ReceiveAsync(destination, cancellationToken).ConfigureAwait(false);

                if (result.MessageType == WebSocketMessageType.Close)
                {
                    var code = socket.CloseStatus;
                    var reason = socket.CloseStatusDescription;
                    await ReplyToCloseAsync(socket, code, reason, cancellationToken).ConfigureAwait(false);
                    return new CloseInfo(code, reason, WasClean: true);
                }

                if (result.Count > _maxMessageSize - length)
                {
                    await TryCloseOutputAsync(
                        socket,
                        WebSocketCloseStatus.MessageTooBig,
                        "Message exceeds configured limit",
                        cancellationToken).ConfigureAwait(false);
                    throw new WebSocketMessageTooBigException(_maxMessageSize);
                }

                length += result.Count;
                if (!result.EndOfMessage)
                    continue;

                receiveBuffer = DispatchMessage(receiveBuffer, length, result.MessageType, cancellationToken);
                length = 0;
                if (receiveBuffer.Length > initialCapacity)
                {
                    // Do not retain a large reassembly buffer for the rest of the connection.
                    var replacement = BufferPool.Rent(_options.ReceiveBufferSize);
                    BufferPool.Return(receiveBuffer);
                    receiveBuffer = replacement;
                }
            }

            throw new OperationCanceledException(cancellationToken);
        }
        finally
        {
            BufferPool.Return(receiveBuffer);
        }
    }

    private byte[] DispatchMessage(
        byte[] buffer,
        int length,
        WebSocketMessageType messageType,
        CancellationToken cancellationToken)
    {
        var asyncHandler = Volatile.Read(ref _messageHandlers)?.Dispatch;
        QueueMessageEvent(buffer.AsMemory(0, length), messageType);

        if (asyncHandler is null)
            return buffer;

        // Only zero-copy callbacks need to retain the current receive buffer.
        var nextReceiveBuffer = BufferPool.Rent(_options.ReceiveBufferSize);
        QueueAsyncMessageHandler(asyncHandler, buffer, length, messageType, cancellationToken);
        return nextReceiveBuffer;
    }

    private void QueueMessageEvent(ReadOnlyMemory<byte> message, WebSocketMessageType messageType)
    {
        var handler = OnMessage;
        if (handler is not null)
        {
            // Event consumers may retain data indefinitely, so the event owns a stable copy.
            QueueUserEvent(
                handler,
                new MessageEventArgs(message.ToArray(), messageType),
                "OnMessage handler");
        }
    }

    private async ValueTask SendTextCoreAsync(string text, CancellationToken cancellationToken)
    {
        if (text.Length == 0)
        {
            await SendCoreAsync(
                ReadOnlyMemory<byte>.Empty,
                WebSocketMessageType.Text,
                endOfMessage: true,
                cancellationToken).ConfigureAwait(false);
            return;
        }

        // An exact-sized pool bucket avoids retaining up to 3x the required memory for common ASCII text.
        var byteCount = Encoding.UTF8.GetByteCount(text);
        var buffer = BufferPool.Rent(byteCount);
        try
        {
            var length = Encoding.UTF8.GetBytes(text.AsSpan(), buffer.AsSpan());
            await SendCoreAsync(
                buffer.AsMemory(0, length),
                WebSocketMessageType.Text,
                endOfMessage: true,
                cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            BufferPool.Return(buffer);
        }
    }

    private async ValueTask SendCoreAsync(
        ReadOnlyMemory<byte> data,
        WebSocketMessageType messageType,
        bool endOfMessage,
        CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        var gateHeld = false;
        ClientWebSocket? socket = null;
        Exception? sendError = null;
        try
        {
            await _sendGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            gateHeld = true;
            socket = GetOpenSocket();
            await socket.SendAsync(data, messageType, endOfMessage, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Once a native send has started, cancellation may leave a partial frame/message.
            // Abort the physical socket so the receive loop can reconnect a clean transport.
            socket?.Abort();
            throw;
        }
        catch (Exception exception)
        {
            sendError = exception;
            throw;
        }
        finally
        {
            if (gateHeld)
                _sendGate.Release();
            // Raise after releasing the gate so an error handler may safely Close or Dispose.
            if (sendError is not null)
                RaiseError(sendError, "Send", willReconnect: false);
        }
    }

    private async ValueTask SendSequenceCoreAsync(
        ReadOnlySequence<byte> data,
        WebSocketMessageType messageType,
        bool endOfMessage,
        CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        var gateHeld = false;
        byte[]? coalesced = null;
        ClientWebSocket? socket = null;
        Exception? sendError = null;
        try
        {
            await _sendGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            gateHeld = true;
            socket = GetOpenSocket();
            // One bounded copy avoids a native frame and write per small segment.
            // Rent only after admission so concurrent waiters don't each pin a buffer.
            if (data.Length <= MaxCoalescedBytes)
            {
                var length = (int)data.Length;
                coalesced = BufferPool.Rent(length);
                data.CopyTo(coalesced);
                await socket.SendAsync(coalesced.AsMemory(0, length), messageType, endOfMessage, cancellationToken)
                    .ConfigureAwait(false);
                return;
            }

            var position = data.Start;
            while (data.TryGet(ref position, out var segment))
            {
                var isLastSegment = !data.TryGet(ref position, out _, advance: false);
                if (segment.IsEmpty && !isLastSegment)
                    continue;

                await socket.SendAsync(
                    segment,
                    messageType,
                    endOfMessage && isLastSegment,
                    cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            socket?.Abort();
            throw;
        }
        catch (Exception exception)
        {
            sendError = exception;
            throw;
        }
        finally
        {
            if (coalesced is not null)
                BufferPool.Return(coalesced);
            if (gateHeld)
                _sendGate.Release();
            if (sendError is not null)
                RaiseError(sendError, "Send", willReconnect: false);
        }
    }

    private async Task StopCoreAsync(
        WebSocketCloseStatus closeStatus,
        string? reason,
        CancellationToken cancellationToken)
    {
        ClientWebSocket? socket;
        CancellationTokenSource? lifetime;
        Task? lifecycle;

        lock (_sync)
        {
            if (!_manualStop)
            {
                _manualStop = true;
                _requestedCloseStatus = closeStatus;
                _requestedCloseReason = reason;
            }
            else
            {
                closeStatus = _requestedCloseStatus;
                reason = _requestedCloseReason;
            }
            socket = _socket;
            lifetime = _lifetimeCts;
            lifecycle = _lifecycleTask;
            if (lifecycle is not null)
                SetState(WebSocketClientState.Closing);
        }

        if (lifecycle is null)
            return;

        if (socket?.State is WebSocketState.Open or WebSocketState.CloseReceived or WebSocketState.CloseSent)
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeout.CancelAfter(_options.CloseTimeout);
            try
            {
                // A concurrent disconnect may already have sent the close frame.
                if (socket.State != WebSocketState.CloseSent)
                    await TryCloseOutputAsync(socket, closeStatus, reason, timeout.Token).ConfigureAwait(false);
                await lifecycle.WaitAsync(timeout.Token).ConfigureAwait(false);
                return;
            }
            catch (OperationCanceledException) when (timeout.IsCancellationRequested)
            {
                socket.Abort();
                TryCancel(lifetime);
                cancellationToken.ThrowIfCancellationRequested();
            }
            catch (Exception exception)
            {
                RaiseError(exception, "Close", willReconnect: false);
                socket.Abort();
                TryCancel(lifetime);
            }
        }
        else
        {
            socket?.Abort();
            TryCancel(lifetime);
        }

        await lifecycle.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    private async Task ReplyToCloseAsync(
        ClientWebSocket socket,
        WebSocketCloseStatus? closeStatus,
        string? reason,
        CancellationToken cancellationToken)
    {
        if (socket.State != WebSocketState.CloseReceived)
            return;

        await TryCloseOutputAsync(
            socket,
            closeStatus ?? WebSocketCloseStatus.NormalClosure,
            reason,
            cancellationToken).ConfigureAwait(false);
    }

    private async Task TryCloseOutputAsync(
        ClientWebSocket socket,
        WebSocketCloseStatus closeStatus,
        string? reason,
        CancellationToken cancellationToken)
    {
        await _sendGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (socket.State is WebSocketState.Open or WebSocketState.CloseReceived)
                await socket.CloseOutputAsync(closeStatus, reason, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _sendGate.Release();
        }
    }

    private bool ShouldReconnect(CloseInfo closeInfo) =>
        closeInfo.Code != WebSocketCloseStatus.NormalClosure || _options.ReconnectOnNormalClosure;

    private bool CanReconnect(int attempt) =>
        _options.AutoReconnect &&
        !_manualStop &&
        (_options.MaxReconnectAttempts == -1 || attempt <= _options.MaxReconnectAttempts);

    private void PrepareReconnect()
    {
        lock (_sync)
        {
            if (_openSignal.Task.IsCompleted)
                _openSignal = NewSignal();
            SetState(WebSocketClientState.Reconnecting);
        }
    }

    private void RaiseOpen(bool isReconnect)
    {
        var handler = OnOpen;
        if (handler is not null)
            QueueUserEvent(handler, new OpenEventArgs(isReconnect), "OnOpen handler");
    }

    private void RaiseClose(
        WebSocketCloseStatus? code,
        string? reason,
        bool wasClean,
        bool willReconnect)
    {
        var handler = OnClose;
        if (handler is not null)
            QueueUserEvent(
                handler,
                new CloseEventArgs(code, reason, wasClean, willReconnect),
                "OnClose handler");
    }

    private void RaiseReconnecting(int attempt, TimeSpan delay, Exception? cause)
    {
        var handler = OnReconnecting;
        if (handler is not null)
            QueueUserEvent(
                handler,
                new ReconnectingEventArgs(
                    attempt,
                    _options.MaxReconnectAttempts,
                    delay,
                    cause),
                "OnReconnecting handler");
    }

    private void RaiseError(Exception exception, string operation, bool willReconnect)
    {
        var handler = OnError;
        if (handler is null)
            return;

        ThreadPool.UnsafeQueueUserWorkItem(
            new ErrorEventWorkItem(
                this,
                handler,
                new ErrorEventArgs(exception, operation, willReconnect)),
            preferLocal: false);
    }

    private void QueueAsyncMessageHandler(
        AsyncMessageHandler handler,
        byte[] buffer,
        int length,
        WebSocketMessageType messageType,
        CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _activeAsyncMessageHandlers);
        var workItem = new AsyncMessageWorkItem(
            this,
            handler,
            buffer,
            length,
            messageType,
            cancellationToken);

        if (ThreadPool.UnsafeQueueUserWorkItem(workItem, preferLocal: false))
        {
            return;
        }

        workItem.ReturnBuffer();
        ReleaseAsyncMessageHandler();
        RaiseError(
            new InvalidOperationException("Unable to queue MessageReceivedAsync handler."),
            "MessageReceivedAsync dispatch",
            willReconnect: false);
    }

    private void InvokeAsyncMessageHandler(AsyncMessageWorkItem workItem)
    {
        var completionPending = false;
        try
        {
            var operation = workItem.Handler(
                this,
                workItem.Message,
                workItem.MessageType,
                workItem.CancellationToken);

            if (!operation.IsCompletedSuccessfully)
            {
                completionPending = true;
                AwaitAsyncMessageHandler(operation, workItem);
                return;
            }

            operation.GetAwaiter().GetResult();
        }
        catch (OperationCanceledException) when (workItem.CancellationToken.IsCancellationRequested)
        {
            // Canceling the connection lifetime is a normal callback termination path.
        }
        catch (Exception exception)
        {
            RaiseError(exception, "MessageReceivedAsync handler", willReconnect: false);
        }
        finally
        {
            if (!completionPending)
                CompleteAsyncMessageHandler(workItem);
        }
    }

    private async void AwaitAsyncMessageHandler(ValueTask operation, AsyncMessageWorkItem workItem)
    {
        try
        {
            await operation.ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (workItem.CancellationToken.IsCancellationRequested)
        {
            // Canceling the connection lifetime is a normal callback termination path.
        }
        catch (Exception exception)
        {
            RaiseError(exception, "MessageReceivedAsync handler", willReconnect: false);
        }
        finally
        {
            CompleteAsyncMessageHandler(workItem);
        }
    }

    private void CompleteAsyncMessageHandler(AsyncMessageWorkItem workItem)
    {
        workItem.ReturnBuffer();
        ReleaseAsyncMessageHandler();
    }

    private void ReleaseAsyncMessageHandler()
    {
        if (Interlocked.Decrement(ref _activeAsyncMessageHandlers) != 0)
            return;

        List<CancellationTokenSource>? sourcesToDispose = null;
        lock (_sync)
        {
            if (Volatile.Read(ref _activeAsyncMessageHandlers) == 0 && _retiredLifetimeSources.Count > 0)
            {
                sourcesToDispose = [.. _retiredLifetimeSources];
                _retiredLifetimeSources.Clear();
            }
        }

        if (sourcesToDispose is null)
            return;

        foreach (var source in sourcesToDispose)
            source.Dispose();
    }

    private void QueueUserEvent<TEventArgs>(
        EventHandler<TEventArgs> handler,
        TEventArgs args,
        string operation)
        where TEventArgs : EventArgs
    {
        ThreadPool.UnsafeQueueUserWorkItem(
            new EventWorkItem<TEventArgs>(this, handler, args, operation),
            preferLocal: false);
    }

    private void InvokeErrorHandler(EventHandler<ErrorEventArgs> handler, ErrorEventArgs args)
    {
        try
        {
            handler(this, args);
        }
        catch
        {
            // Error handlers must never tear down the transport or recurse into OnError.
        }
    }

    private void InvokeUserEvent<TEventArgs>(
        EventHandler<TEventArgs> handler,
        TEventArgs args,
        string operation)
        where TEventArgs : EventArgs
    {
        try
        {
            handler(this, args);
        }
        catch (Exception exception)
        {
            RaiseError(exception, operation, willReconnect: false);
        }
    }

    private string BuildCookieHeader()
    {
        if (_cookies.Count == 0)
            return string.Empty;

        var builder = new StringBuilder();
        foreach (var cookie in _cookies.Values)
        {
            if (cookie.Expired)
                continue;
            if (builder.Length > 0)
                builder.Append("; ");
            builder.Append(cookie.Name).Append('=').Append(cookie.Value);
        }
        return builder.ToString();
    }

    private ClientWebSocket GetOpenSocket()
    {
        var socket = Volatile.Read(ref _socket);

        return State == WebSocketClientState.Open && socket?.State == WebSocketState.Open
            ? socket
            : throw new InvalidOperationException("The WebSocket is not open.");
    }

    private static void ValidateMessageType(WebSocketMessageType messageType)
    {
        if (messageType is not (WebSocketMessageType.Text or WebSocketMessageType.Binary))
            throw new ArgumentOutOfRangeException(nameof(messageType), "Only text and binary messages may be sent.");
    }

    private static void ValidateCloseReason(string? reason)
    {
        if (reason is not null && Encoding.UTF8.GetByteCount(reason) > 123)
            throw new ArgumentException("A WebSocket close reason cannot exceed 123 UTF-8 bytes.", nameof(reason));
    }

    private static void TryCancel(CancellationTokenSource? cancellationTokenSource)
    {
        try
        {
            cancellationTokenSource?.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private void SetState(WebSocketClientState state) => Volatile.Write(ref _state, (int)state);

    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

    private static TaskCompletionSource NewSignal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public void Dispose()
    {
        DisposeAsync().AsTask().GetAwaiter().GetResult();
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        await StopCoreAsync(
            WebSocketCloseStatus.NormalClosure,
            "Client disposed",
            CancellationToken.None).ConfigureAwait(false);
        GC.SuppressFinalize(this);
    }

    private readonly record struct CloseInfo(
        WebSocketCloseStatus? Code,
        string? Reason,
        bool WasClean);

    private sealed class MessageHandlers
    {
        public AsyncMessageHandler Original { get; }
        public AsyncMessageHandler Dispatch { get; }

        public MessageHandlers(AsyncMessageHandler handler)
        {
            Original = handler;
            // Multicast delegates return only the last ValueTask. Keep the buffer until all finish.
            var subscribers = handler.GetInvocationList();
            Dispatch = subscribers.Length == 1 ? handler : async (client, data, type, token) =>
            {
                var pending = new Task[subscribers.Length];
                for (var i = 0; i < subscribers.Length; i++)
                    pending[i] = InvokeAsync((AsyncMessageHandler)subscribers[i], client, data, type, token);
                await Task.WhenAll(pending).ConfigureAwait(false);
            };
        }

        private static async Task InvokeAsync(AsyncMessageHandler handler, WebSocketClient client,
            ReadOnlyMemory<byte> data, WebSocketMessageType type, CancellationToken token)
        {
            await handler(client, data, type, token).ConfigureAwait(false);
        }
    }

    private sealed class EventWorkItem<TEventArgs>(
        WebSocketClient client,
        EventHandler<TEventArgs> handler,
        TEventArgs args,
        string operation) : IThreadPoolWorkItem
        where TEventArgs : EventArgs
    {
        void IThreadPoolWorkItem.Execute() => client.InvokeUserEvent(handler, args, operation);
    }

    private sealed class ErrorEventWorkItem(
        WebSocketClient client,
        EventHandler<ErrorEventArgs> handler,
        ErrorEventArgs args) : IThreadPoolWorkItem
    {
        void IThreadPoolWorkItem.Execute() => client.InvokeErrorHandler(handler, args);
    }

    private sealed class AsyncMessageWorkItem(
        WebSocketClient client,
        AsyncMessageHandler handler,
        byte[] buffer,
        int length,
        WebSocketMessageType messageType,
        CancellationToken cancellationToken) : IThreadPoolWorkItem
    {
        private byte[]? _buffer = buffer;

        public AsyncMessageHandler Handler { get; } = handler;

        public ReadOnlyMemory<byte> Message =>
            (_buffer ?? throw new ObjectDisposedException(nameof(AsyncMessageWorkItem))).AsMemory(0, length);

        public WebSocketMessageType MessageType { get; } = messageType;

        public CancellationToken CancellationToken { get; } = cancellationToken;

        void IThreadPoolWorkItem.Execute() => client.InvokeAsyncMessageHandler(this);

        public void ReturnBuffer()
        {
            var rentedBuffer = Interlocked.Exchange(ref _buffer, null);
            if (rentedBuffer is not null)
                BufferPool.Return(rentedBuffer);
        }
    }
}
