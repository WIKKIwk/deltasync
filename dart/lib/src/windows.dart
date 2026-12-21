part of 'client.dart';

/// A window response can be handled without parsing the diagnostic text.
enum DeltaWindowErrorCode { denied, busy, unavailable, unknown }

/// A server refusal on a named stream. Existing StateError handlers still work.
/// Denial ends the stream. Other codes go to [DeltaWindows.onError] and retry.
final class DeltaWindowError extends StateError {
  final DeltaWindowErrorCode code;

  DeltaWindowError._denied()
      : code = DeltaWindowErrorCode.denied,
        super('DeltaSync window denied');

  DeltaWindowError._temporary(String reply)
      : code = switch (reply) {
          '!busy' => DeltaWindowErrorCode.busy,
          '!unavailable' => DeltaWindowErrorCode.unavailable,
          _ => DeltaWindowErrorCode.unknown,
        },
        super('Window $reply');
}

const _resumeProtocol = 'deltasync.resume.v1';

typedef _Request = ({String open, bool warm, StreamSink<dynamic> replies});

/// Named views sharing a single physical connection for one authorized scope.
/// Reuse this instance and await close(clearCache: true) at logout.
class DeltaWindows {
  final Uri endpoint;
  final ViewCache? cache;
  final StreamChannel<dynamic> Function(Uri)? _connect;
  final Duration Function(int)? _retry;
  final void Function(String, Object)? onError;
  final _views = <String, DeltaSync>{};
  final _pending = <int, _Request>{};
  StreamChannel<dynamic>? _socket;
  StreamSubscription<dynamic>? _incoming;
  bool _ready = false;
  bool _offerResume = true;
  bool _closed = false;
  int _next = 0;

  DeltaWindows(this.endpoint,
      {this.cache,
      this.onError,
      StreamChannel<dynamic> Function(Uri)? connect,
      Duration Function(int)? retryDelay})
      : _connect = connect,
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
      final fields = jsonDecode(hello as String) as Map<String, dynamic>;
      final request = (
        warm: fields['cursor'] != null,
        open: jsonEncode({...fields, 'op': 'open', 'window': name, 'id': id}),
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
    final offer = _connect == null &&
        _offerResume &&
        _pending.values.first.warm &&
        _views.length > 1;
    try {
      final socket = _socket = _connect?.call(endpoint) ??
          WebSocketChannel.connect(endpoint,
              protocols: offer ? const [_resumeProtocol] : null);
      void lost(Object error) {
        if (!identical(_socket, socket)) return;
        // Browsers can reject upgrades when older servers select no
        // protocol. Let the normal retry proceed without an offer.
        if (offer && !_ready) _offerResume = false;
        _lost(error);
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
          request.replies.addError(DeltaWindowError._denied());
        } else if (body.startsWith('!')) {
          request.replies.addError(DeltaWindowError._temporary(body));
        } else {
          request.replies.add(body);
        }
      }, onError: lost, onDone: () => lost(StateError('Socket closed')));
      void sendOpens() {
        if (!identical(socket, _socket)) return;
        _ready = true;
        final opens = _pending.values.toList();
        var i = 0;
        if (socket is WebSocketChannel &&
            socket.protocol == _resumeProtocol &&
            opens.length >= 2 &&
            opens[0].warm &&
            opens[1].warm) {
          final pair = jsonEncode(opens.take(2).map((request) {
            final msg = jsonDecode(request.open) as Map;
            final cursor = msg['cursor'] as Map;
            return [
              msg['id'],
              msg['window'],
              cursor['epoch'],
              cursor['rev'],
              msg['set_many'] == true
            ];
          }).toList());
          if (utf8.encode(pair).length <= 4096) {
            _send(pair);
            i = 2;
          }
        }
        for (; i < opens.length; i++) {
          if (!identical(socket, _socket)) return;
          _send(opens[i].open);
        }
      }

      if (socket is WebSocketChannel) {
        unawaited(socket.ready.then((_) => sendOpens()).catchError(lost));
      } else {
        sendOpens();
      }
    } catch (error) {
      if (offer) _offerResume = false;
      _lost(error);
    }
  }

  void _lost(Object error) {
    final socket = _socket;
    if (socket is WebSocketChannel && socket.closeCode == 1008) {
      // A policy close covers this entire transport, including detached
      // views and views still restoring or waiting for a retry.
      _closed = true;
      _pending.clear();
      unawaited(_disconnect());
      for (final view in _views.values) {
        view._deny(DeltaWindowError._denied());
      }
      return;
    }
    final requests = _pending.values.toList();
    _pending.clear();
    unawaited(_disconnect());
    for (final request in requests) {
      request.replies.addError(error);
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
