import 'dart:async';
import 'dart:convert';
import 'dart:math';
import 'package:stream_channel/stream_channel.dart';
import 'package:web_socket_channel/web_socket_channel.dart';
import 'view.dart';
import 'cache.dart';

part 'windows.dart';

/// One instance per authorized view. Subscribers share a single live socket.
/// Dispose and clear on logout before creating a different account's client.
class DeltaSync {
  final Uri endpoint;
  final ViewCache? cache;
  final StreamChannel<dynamic> Function(Uri) _connect;
  final Duration Function(int) _retry;
  final void Function(Object)? onError;
  final _listeners = <MultiStreamController<DeltaView>>{};
  DeltaView? _current;
  DeltaView? get current => _current;
  StreamSubscription<dynamic>? _subscription;
  StreamChannel<dynamic>? _socket;
  Timer? _timer;
  Timer? _save;
  Future<void> _writing = Future.value();
  int _generation = 0;
  int _attempt = 0;
  bool _closed = false;

  DeltaSync(this.endpoint,
      {this.cache,
      this.onError,
      StreamChannel<dynamic> Function(Uri)? connect,
      Duration Function(int)? retryDelay})
      : _connect = connect ?? WebSocketChannel.connect,
        _retry = retryDelay ?? _backoff {
    if (!{'ws', 'wss'}.contains(endpoint.scheme) ||
        endpoint.host.isEmpty ||
        endpoint.hasFragment) {
      throw ArgumentError('Expected a ws:// or wss:// URL');
    }
  }

  static Duration _backoff(int attempt) {
    final ceiling = min(30, 1 << min(5, attempt)) * 1000;
    return Duration(
        milliseconds: ceiling ~/ 2 + Random().nextInt(ceiling ~/ 2));
  }

  Stream<DeltaView> watch() => Stream.multi((out) {
        if (_closed) {
          out.close();
          return;
        }
        _listeners.add(out);
        final initial = _current;
        if (initial != null) out.add(initial);
        out.onCancel = () {
          _listeners.remove(out);
          if (_listeners.isEmpty) {
            _stop();
            _flush();
            _current = _current?.disconnected();
          }
        };
        if (_listeners.length == 1) unawaited(_start(++_generation));
      }, isBroadcast: true);

  void _emit(DeltaView view) {
    _current = view;
    for (final out in _listeners) {
      out.add(view);
    }
  }

  Future<void> _start(int generation) async {
    if (_current == null && cache != null) {
      try {
        final restored = await cache!
            .load(endpoint)
            .timeout(const Duration(milliseconds: 500));
        if (generation == _generation && restored != null) _emit(restored);
      } catch (error) {
        if (generation == _generation) onError?.call(error);
      }
    }
    if (generation == _generation) _open();
  }

  void _open() {
    final generation = ++_generation;
    void fail(Object error, {bool reset = false}) {
      if (generation != _generation) return;
      final denied = (error is DeltaWindowError &&
              error.code == DeltaWindowErrorCode.denied) ||
          (_socket is WebSocketChannel &&
              (_socket as WebSocketChannel).closeCode == 1008);
      if (denied) {
        _deny(error);
        return;
      }
      _stop();
      if (reset) {
        if (_current?.live == true) _emit(_current!.disconnected());
        _save?.cancel();
        _save = null;
        _current = null;
        _writing = _clear();
      } else if (_current?.live == true) {
        _flush();
        _emit(_current!.disconnected());
      }
      _timer = Timer(_retry(_attempt++), _open);
      onError?.call(error);
    }

    try {
      final socket = _socket = _connect(endpoint);
      _timer = Timer(const Duration(seconds: 10),
          () => fail(TimeoutException('DeltaSync handshake')));
      _subscription = socket.stream.listen((message) {
        if (generation != _generation) return;
        try {
          if (message is! String) {
            throw const FormatException('Text frame expected');
          }
          final view = DeltaView.decode(message, previous: _current);
          _timer?.cancel();
          _attempt = 0;
          _emit(view);
          if (cache != null) {
            _save ??= Timer(const Duration(milliseconds: 300), _flush);
          }
        } on FormatException catch (error) {
          fail(error, reset: true);
        }
      },
          onError: (Object error) => fail(error),
          onDone: () => fail(StateError('Socket closed')));
      void hello() {
        if (generation == _generation) {
          socket.sink.add(_current?.hello ?? '{"v":1,"set_many":true}');
        }
      }

      if (socket is WebSocketChannel) {
        unawaited(socket.ready
            .then((_) => hello())
            .catchError((Object e) => fail(e)));
      } else {
        hello();
      }
    } catch (error) {
      fail(error);
    }
  }

  void _deny(Object error) {
    for (final out in _listeners) {
      out.addError(error);
    }
    // Automatic policy shutdown has no caller to await the error.
    // _clear reports storage failures through onError.
    unawaited(close(clearCache: true).catchError((Object _) {}));
  }

  void _stop() {
    _generation++;
    _timer?.cancel();
    unawaited(_subscription?.cancel().catchError((Object _) {}));
    _subscription = null;
    final socket = _socket;
    _socket = null;
    if (socket != null) unawaited(_shutdown(socket));
  }

  Future<void> _shutdown(StreamChannel<dynamic> socket) async {
    try {
      await socket.sink.close();
    } catch (_) {/* transport already gone */}
  }

  void _flush() {
    if (_save == null) return;
    _save!.cancel();
    _save = null;
    final view = _current;
    if (cache != null && view != null && view.live) {
      _writing = cache!.save(endpoint, view).catchError((Object error) {
        onError?.call(error);
      });
    }
  }

  Future<void> _clear({bool propagate = false}) async {
    try {
      await cache?.clear(endpoint);
    } catch (error) {
      onError?.call(error);
      if (propagate) rethrow;
    }
  }

  /// Logout drains pending writes and clears RAM even if removal fails.
  /// Await the error and retry with clearCache: true before reusing the scope.
  Future<void> close({bool clearCache = false}) async {
    _closed = true;
    _stop();
    if (clearCache) {
      _save?.cancel();
      _save = null;
      _writing = _clear(propagate: true);
    } else {
      _flush();
    }
    _current = null;
    for (final out in _listeners.toList()) {
      out.close();
    }
    _listeners.clear();
    await _writing;
  }
}
