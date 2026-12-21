part of 'client.dart';

class _WindowDenied extends StateError {
  _WindowDenied() : super('DeltaSync window denied');
}

typedef _Request = ({String open, StreamSink<dynamic> replies});

/// Named views sharing a single physical connection for one authorized scope.
/// Reuse this instance and await close(clearCache: true) at logout.
class DeltaWindows {
  final Uri endpoint;
  final ViewCache? cache;
  final StreamChannel<dynamic> Function(Uri) _connect;
  final Duration Function(int)? _retry;
  final void Function(String, Object)? onError;
  final _views = <String, DeltaSync>{};
  final _pending = <int, _Request>{};
  StreamChannel<dynamic>? _socket;
  StreamSubscription<dynamic>? _incoming;
  bool _ready = false;
  bool _closed = false;
  int _next = 0;

  DeltaWindows(this.endpoint,
      {this.cache,
      this.onError,
      StreamChannel<dynamic> Function(Uri)? connect,
      Duration Function(int)? retryDelay})
      : _connect = connect ?? WebSocketChannel.connect,
        _retry = retryDelay {
    if (!{'ws', 'wss'}.contains(endpoint.scheme) ||
        endpoint.host.isEmpty ||
        endpoint.hasFragment) {
      throw ArgumentError('Expected a ws:// or wss:// URL');
    }
  }

  DeltaView? current(String window) => _views[window]?.current;

  /// Subscribers of the same name share the same RAM view and cursor.
  /// Cancelling the last subscriber detaches just that window.
  Stream<DeltaView> watch(String window) {
    if (_closed) return const Stream.empty();
    if (window.trim().isEmpty || utf8.encode(window).length > 128) {
      throw ArgumentError.value(window, 'window');
    }
    return _views.putIfAbsent(window, () {
      final base = cache;
      return DeltaSync(endpoint,
          cache: base == null
              ? null
              : ViewCache(base.store,
                  scope: jsonEncode(['windows', base.scope, window]),
                  maxAge: base.maxAge,
                  maxBytes: base.maxBytes),
          onError: (error) => onError?.call(window, error),
          retryDelay: _retry,
          connect: (_) => _attach(window));
    }).watch();
  }

  // Present the ordinary v1 client with its own channel. Cache restoration,
  // cursor checks, retry and journal writes remain local to that view.
  StreamChannel<dynamic> _attach(String name) {
    final pipe = StreamChannelController<dynamic>();
    int? tag;
    pipe.local.stream.listen((hello) {
      if (_closed) return;
      final id = tag = ++_next;
      final request = (
        open: jsonEncode({
          ...jsonDecode(hello as String) as Map<String, dynamic>,
          'op': 'open',
          'window': name,
          'id': id
        }),
        replies: pipe.local.sink
      );
      _pending[id] = request;
      if (_socket == null) {
        _start();
      } else if (_ready) {
        _send(request.open);
      }
    }, onDone: () {
      final id = tag;
      if (id == null || _pending.remove(id) == null) return;
      if (_pending.isEmpty) {
        unawaited(_disconnect());
      } else if (_ready) {
        _send(jsonEncode({'v': 1, 'op': 'close', 'id': id}));
      }
    });
    return pipe.foreign;
  }

  void _send(String text) {
    try {
      _socket!.sink.add(text);
    } catch (error) {
      _lost(error);
    }
  }

  void _start() {
    try {
      final socket = _socket = _connect(endpoint);
      void lost(Object error) {
        if (identical(_socket, socket)) _lost(error);
      }

      _incoming = socket.stream.listen((data) {
        if (!identical(socket, _socket)) return;
        final split = data is String ? data.indexOf('\n') : -1;
        final id = split > 0 && split <= 10
            ? int.tryParse((data as String).substring(0, split))
            : null;
        if (id == null || id < 1 || id > _next) {
          lost(const FormatException('Invalid DeltaSync window tag'));
          return;
        }
        final request = _pending[id];
        if (request == null) return; // A reply raced a local unsubscribe.
        final body = (data as String).substring(split + 1);
        if (body == '!denied') {
          request.replies.addError(_WindowDenied());
        } else if (body.startsWith('!')) {
          request.replies.addError(StateError('Window $body'));
        } else {
          request.replies.add(body);
        }
      }, onError: lost, onDone: () => lost(StateError('Socket closed')));
      void sendOpens() {
        if (!identical(socket, _socket)) return;
        _ready = true;
        for (final request in _pending.values.toList()) {
          if (!identical(socket, _socket)) return;
          _send(request.open);
        }
      }

      if (socket is WebSocketChannel) {
        unawaited(socket.ready.then((_) => sendOpens()).catchError(lost));
      } else {
        sendOpens();
      }
    } catch (error) {
      _lost(error);
    }
  }

  void _lost(Object error) {
    final socket = _socket;
    final denied = socket is WebSocketChannel && socket.closeCode == 1008;
    final requests = _pending.values.toList();
    _pending.clear();
    unawaited(_disconnect());
    for (final request in requests) {
      request.replies.addError(denied ? _WindowDenied() : error);
    }
  }

  Future<void> _disconnect() async {
    final socket = _socket;
    final incoming = _incoming;
    _socket = null;
    _incoming = null;
    _ready = false;
    try {
      await incoming?.cancel();
    } catch (_) {}
    try {
      await socket?.sink.close();
    } catch (_) {}
  }

  /// Close all views and optionally remove each opened window's stored data.
  Future<void> close({bool clearCache = false}) async {
    _closed = true;
    _pending.clear();
    await Future.wait<void>([
      _disconnect(),
      for (final view in _views.values) view.close(clearCache: clearCache),
    ]);
  }
}
