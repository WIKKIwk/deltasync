import 'dart:async';
import 'dart:convert';
import 'dart:math' show Random;
import 'package:crypto/crypto.dart';
import 'checksum.dart' if (dart.library.ffi) 'checksum_native.dart';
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

/// Internal hint for stores where flushing a partial page is expensive.
abstract interface class JournalLayout implements AppendSnapshotStore {
  int get journalAlignment;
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
  // Keep the full SHA-256 digest. New journal lines use 44 characters
  // instead of 64. The checkpoint and storage keys retain their hex form.
  String _journalHash(String text) =>
      base64Encode(sha256.convert(utf8.encode(text)).bytes);

  String _key(Uri uri) => _hash(jsonEncode([
        1,
        uri.scheme,
        uri.host,
        uri.port,
        uri.path,
        Map.of(uri.queryParametersAll)..remove("ticket"),
        scope
      ]));

  // Native stores append a logical journal. Deterministic key/value slots allow
  // logout to erase every record even if a slot is missing or corrupt.
  static const _slots = 128;
  static const _maxLines = 4096;
  String _slot(String key, int i) => _hash('journal-v1\n$key\n$i');
  final _failedClears = <String>{};
  _Head? _head;
  _Save? _waiting;

  Future<DeltaView?> load(Uri uri) {
    _waiting = null;
    return _enqueue(() => _load(_key(uri)));
  }

  Future<DeltaView?> _load(String key) async {
    _head = null;
    if (_failedClears.contains(key)) return null;
    final data = await store.read(key);
    if (data == null || data.length > maxBytes) return null;
    final lines = data.split('\n');
    if (lines.length < 3 || lines.length > 3 + _maxLines) return null;
    final initial = int.tryParse(lines.first.split('.').first);
    var digest = lines[1];
    if (initial == null || digest.length != key.length) return null;
    // Both the scoped key in the checksum input and the verified digest
    // in the file are 64 ASCII bytes. Reuse the encoded checkpoint length.
    final input = '$key\n${lines.first}\n${lines[2]}';
    final encoded = utf8.encode(input);
    var bytes = encoded.length;
    if (lines.length > 3) {
      bytes += utf8.encode(data.substring(input.length)).length;
    }
    if (bytes > maxBytes || digest != checkpointDigest(encoded)) return null;
    var stamp = initial;
    late DeltaView view;
    try {
      view = decodeCheckpoint(lines[2]);
    } on FormatException {
      return null;
    }

    final native = store is AppendSnapshotStore;
    var count = 0;
    var damaged = false;
    // Commit a batch only after every frame verifies. After a torn tail
    // restore the last proven cursor and replace the file on next save.
    while (native ? count + 3 < lines.length : count < _slots) {
      final line =
          native ? lines[count + 3] : await store.read(_slot(key, count));
      if (line == null) break;
      if (!native) {
        bytes += utf8.encode(line).length;
        if (bytes > maxBytes) return null;
      }
      final split = line.indexOf(':');
      final body = line.indexOf(':', split + 1);
      final time = split > 0 ? int.tryParse(line.substring(0, split)) : null;
      final legacy = body == split + 65;
      if (time == null || (!legacy && body != split + 45)) {
        damaged = true;
        break;
      }
      final hash = line.substring(split + 1, body);
      final payload = line.substring(body + 1);
      final input = '$digest\n$time\n$payload';
      if (hash != (legacy ? _hash(input) : _journalHash(input))) {
        damaged = true;
        break;
      }
      try {
        view = replayJournal(view, payload);
      } on FormatException {
        damaged = true;
        break;
      }
      digest = hash;
      stamp = time;
      count++;
    }
    final age = DateTime.now().millisecondsSinceEpoch - stamp;
    if (age < 0 || age >= maxAge.inMilliseconds) return null;
    if (!damaged) {
      _head = _Head(key, trackForCache(view), digest, bytes, count);
    }
    return view.disconnected();
  }

  Future<void> save(Uri uri, DeltaView view) {
    if (!view.live) return Future.value();
    final key = _key(uri);
    trackForCache(view);
    final waiting = _waiting;
    if (waiting != null && waiting.key == key) {
      waiting.view = view;
      return waiting.done;
    }
    final job = _waiting = _Save(key, view);
    return job.done = _enqueue(() async {
      if (identical(_waiting, job)) _waiting = null;
      await _persist(key, job.view);
    });
  }

  Future<void> _persist(String key, DeltaView view) async {
    final head = _head;
    final target = store;
    final native = target is AppendSnapshotStore;
    final stamp = DateTime.now().millisecondsSinceEpoch;
    final token = trackForCache(view);
    if (head != null &&
        head.key == key &&
        head.count < (native ? _maxLines : _slots)) {
      final payload = journalSince(view, head.token);
      if (payload != null) {
        final digest = _journalHash('${head.digest}\n$stamp\n$payload');
        final line = '$stamp:$digest:$payload';
        final bytes = head.bytes + utf8.encode(line).length + (native ? 1 : 0);
        if (bytes <= maxBytes) {
          // After an uncertain write always rebase instead of appending twice.
          _head = null;
          if (native) {
            await target.append(key, '\n$line', head.bytes);
          } else {
            await target.write(_slot(key, head.count), line);
          }
          cacheCommitted(view);
          _head = _Head(key, token, digest, bytes, head.count + 1);
          return;
        }
      }
    }

    // Legacy three-line snapshots remain readable. Give key/value snapshots
    // a fresh generation so stale slots cannot match a same-millisecond save.
    final generation =
        native ? '$stamp' : '$stamp.${Random().nextInt(1 << 30)}';
    var data = encodeCheckpoint(view);
    // ASCII timestamp, two newlines and a SHA-256 hex digest.
    var bytes = generation.length + 2 + 64 + utf8.encode(data).length;
    if (bytes > maxBytes) return _remove(key);
    if (target is JournalLayout) {
      final page = target.journalAlignment;
      if (page > 1) {
        final padding = (-bytes) % page;
        // Checksum ordinary JSON whitespace. Bound its cost to 1% and
        // leave a page for the journal even with a tight custom byte cap.
        if (padding > 0 &&
            padding <= bytes ~/ 100 &&
            bytes + padding + page <= maxBytes) {
          data += ' ' * padding;
          bytes += padding;
        }
      }
    }
    final digest = checkpointDigest(utf8.encode('$key\n$generation\n$data'));
    final record = '$generation\n$digest\n$data';
    _head = null;
    await target.write(key, record);
    if (!native &&
        (head?.key == key
            ? head!.count > 0
            : await target.read(_slot(key, 0)) != null)) {
      await _dropSlots(key);
    }
    cacheCommitted(view);
    _head = _Head(key, token, digest, bytes, 0);
  }

  Future<void> clear(Uri uri) {
    _waiting = null;
    return _enqueue(() => _remove(_key(uri)));
  }

  Future<void> _dropSlots(String key) async {
    await Future.wait(
        [for (var i = 0; i < _slots; i++) store.remove(_slot(key, i))]);
  }

  Future<void> _remove(String key) async {
    _head = null;
    _failedClears.add(key);
    await Future.wait([
      _removeBase(key),
      if (store is! AppendSnapshotStore) _dropSlots(key),
    ]);
    _failedClears.remove(key);
  }

  Future<void> _removeBase(String key) async {
    try {
      await store.remove(key);
    } catch (_) {
      // Some stores permit replacement but deny deletion. Invalidate the
      // checkpoint if possible and still report the original removal error.
      try {
        await store.write(key, '');
      } catch (_) {
        // This instance refuses to restore the scope until a successful retry.
      }
      rethrow;
    }
  }

  Future<T> _enqueue<T>(Future<T> Function() run) {
    final operation = _pending.then((_) => run());
    _pending = operation.then<void>((_) {}, onError: (Object _) {});
    return operation;
  }
}

class _Head {
  final String key;
  final Object token;
  final String digest;
  final int bytes;
  final int count;
  _Head(this.key, this.token, this.digest, this.bytes, this.count);
}

class _Save {
  final String key;
  DeltaView view;
  late final Future<void> done;
  _Save(this.key, this.view);
}
