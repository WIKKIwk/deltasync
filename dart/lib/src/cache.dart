import 'dart:async';
import 'dart:convert';
import 'package:crypto/crypto.dart';
import 'view.dart';

/// Implement with an application store, or import deltasync_io.dart on native.
abstract interface class SnapshotStore {
  Future<String?> read(String key);
  Future<void> write(String key, String value);
  Future<void> remove(String key);
}

/// Optional storage capability for appending one journal record at a time.
/// A length mismatch must fail without modifying the existing contents.
abstract interface class AppendSnapshotStore implements SnapshotStore {
  Future<void> append(String key, String value, int expectedBytes);
}

/// Use one instance per authorized view, including tenant, account, grants and
/// query in scope. The URL's query may contain a short-lived ticket.
class ViewCache {
  final SnapshotStore store;
  final String scope;
  final Duration maxAge;
  final int maxBytes;
  Future<void> _pending = Future.value();
  ViewCache(this.store,
      {required this.scope,
      this.maxAge = const Duration(days: 7),
      this.maxBytes = 16 * 1024 * 1024}) {
    if (scope.trim().isEmpty || maxAge <= Duration.zero || maxBytes <= 0) {
      throw ArgumentError(
          'A cache needs an explicit scope and positive limits');
    }
  }
  String _hash(String text) => sha256.convert(utf8.encode(text)).toString();
  String _key(Uri uri) => _hash(jsonEncode([
        1,
        uri.scheme,
        uri.host,
        uri.port,
        uri.path,
        Map.of(uri.queryParametersAll)..remove("ticket"),
        scope
      ]));

  Future<DeltaView?> load(Uri uri) async {
    await _pending;
    final key = _key(uri);
    final data = await store.read(key);
    if (data == null) return null;
    try {
      if (data.length > maxBytes || utf8.encode(data).length > maxBytes) {
        return null;
      }
      final parts = data.split('\n');
      if (parts.length != 3) return null;
      final age =
          DateTime.now().millisecondsSinceEpoch - int.parse(parts.first);
      if (age < 0 ||
          age >= maxAge.inMilliseconds ||
          parts[1] != _hash('$key\n${parts.first}\n${parts.last}')) {
        return null;
      }
      return DeltaView.decode(parts.last).disconnected();
    } on FormatException {
      return null;
    }
  }

  Future<void> save(Uri uri, DeltaView view) {
    if (!view.live) return Future.value();
    final key = _key(uri);
    final stamp = DateTime.now().millisecondsSinceEpoch;
    final data = view.encode();
    final digest = _hash('$key\n$stamp\n$data');
    final record = '$stamp\n$digest\n$data';
    if (utf8.encode(record).length > maxBytes) return clear(uri);
    return _enqueue(() => store.write(key, record));
  }

  Future<void> clear(Uri uri) => _enqueue(() => store.remove(_key(uri)));
  Future<void> _enqueue(Future<void> Function() run) {
    final operation = _pending.then((_) => run());
    _pending = operation.catchError((Object _) {});
    return operation;
  }
}
