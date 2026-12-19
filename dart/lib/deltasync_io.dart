import 'dart:convert';
import 'dart:io';
import 'src/cache.dart' show JournalLayout;

/// Use an app-private directory. Data is stored as plaintext. Keep each
/// snapshot and its optional .parts directory together, with a single writer.
class FileSnapshotStore implements JournalLayout {
  static final _validKey = RegExp(r'^[0-9a-f]{64}$');

  // Start the journal on a fresh VM page on Apple silicon. Keep other
  // platforms and small checkpoints byte-for-byte compatible.
  @override
  int get journalAlignment => Platform.isMacOS || Platform.isIOS ? 16384 : 1;

  // Keep frequent flushes near the start of a page, without rewriting old
  // records. Bound both the number of files and the work on a cold open.
  // At 3 KiB, typical small appends still fit in one 4 KiB disk block.
  // Never split a record. After the cap, extend the final file normally.
  static const _rotateAfter = 3 * 1024;
  static const _maxParts = 128;
  _Tail? _tail;

  final Directory directory;
  FileSnapshotStore(this.directory);
  File _file(String key) {
    if (!_validKey.hasMatch(key)) {
      throw ArgumentError('Bad key');
    }
    return File('${directory.path}/$key.snapshot');
  }

  Directory _parts(File base) => Directory('${base.path}.parts');

  Future<List<(int, File)>> _list(File base) async {
    final dir = _parts(base);
    if (!await dir.exists()) return [];
    final items = <(int, File)>[];
    await for (final entry in dir.list(followLinks: false)) {
      final name = entry.path.substring(dir.path.length + 1);
      // File managers may add hidden metadata to the directory.
      if (name.startsWith('.')) continue;
      final offset = int.tryParse(name);
      if (entry is! File ||
          offset == null ||
          offset <= 0 ||
          name != '$offset' ||
          items.length >= _maxParts) {
        throw const FormatException('Invalid journal segment');
      }
      items.add((offset, entry));
    }
    items.sort((a, b) => a.$1.compareTo(b.$1));
    return items;
  }

  @override
  Future<String?> read(String key) async {
    final file = _file(key);
    if (!await file.exists()) return null;
    final (bytes, parts) = await (file.readAsBytes(), _list(file)).wait;
    // A power loss may split a UTF-8 code point in the last journal entry.
    // Each record is independently checksummed before use.
    final text = utf8.decode(bytes, allowMalformed: true);
    if (parts.isEmpty) {
      _tail = _Tail(key, file, 0, 0);
      return text;
    }
    final out = StringBuffer(text);
    var position = bytes.length;
    for (var i = 0; i < parts.length; i += 16) {
      final batch = parts.skip(i).take(16);
      final chunks = await Future.wait(batch.map((p) => p.$2.readAsBytes()));
      for (var j = 0; j < chunks.length; j++) {
        if (parts[i + j].$1 != position) {
          // Mark the broken suffix so ViewCache will rebase before appending.
          _tail = null;
          return '$out\n';
        }
        out.write(utf8.decode(chunks[j], allowMalformed: true));
        position += chunks[j].length;
      }
    }
    _tail = _Tail(key, parts.last.$2, parts.last.$1, parts.length);
    return out.toString();
  }

  @override
  Future<void> write(String key, String value) async {
    final target = _file(key);
    await directory.create(recursive: true);
    // Keep the pending path scoped so logout can remove an interrupted
    // checkpoint without touching other users in the same directory.
    final temp = File('${target.path}.pending');
    try {
      await temp.writeAsString(value, flush: true);
      await temp.rename(target.path);
      _tail = null;
      await _removeParts(target);
      _tail = _Tail(key, target, 0, 0);
    } catch (_) {
      await _delete(temp);
      rethrow;
    }
  }

  @override
  Future<void> append(String key, String value, int expectedBytes) async {
    var tail = _tail;
    if (tail == null || tail.key != key) {
      final base = _file(key);
      final parts = await _list(base);
      tail = parts.isEmpty
          ? _Tail(key, base, 0, 0)
          : _Tail(key, parts.last.$2, parts.last.$1, parts.length);
    }
    final page = journalAlignment;
    final local = expectedBytes - tail.offset;
    // Decide from the current length, independent of the incoming data.
    // A retry at the same boundary must check the same destination.
    final used = tail.count > 0 || page <= 1 ? local : local % page;
    if (page > 1 &&
        tail.count < _maxParts &&
        used >= _rotateAfter &&
        (tail.count > 0 || local >= page)) {
      if (await tail.file.length() != local) {
        throw StateError('DeltaSync cache length changed');
      }
      final dir = _parts(_file(key));
      if (tail.count == 0) await dir.create();
      tail = _Tail(key, File('${dir.path}/$expectedBytes'), expectedBytes,
          tail.count + 1);
    }
    final file = await tail.file.open(mode: FileMode.append);
    try {
      if (await file.length() != expectedBytes - tail.offset) {
        throw StateError('DeltaSync cache length changed');
      }
      await file.writeString(value);
      await file.flush();
      _tail = tail;
    } finally {
      await file.close();
    }
  }

  @override
  Future<void> remove(String key) async {
    final file = _file(key);
    if (_tail?.key == key) _tail = null;
    await Future.wait([
      _delete(file),
      _delete(File('${file.path}.pending')),
      _removeParts(file)
    ]);
  }

  Future<void> _removeParts(File base) async {
    final dir = _parts(base);
    try {
      await dir.delete(recursive: true);
    } on PathNotFoundException {
      // An unsegmented checkpoint has no companion directory.
    }
  }

  Future<void> _delete(File file) async {
    try {
      await file.delete();
    } on PathNotFoundException {
      // Empty caches and retries are successful. Other errors must surface.
    }
  }
}

class _Tail {
  final String key;
  final File file;
  final int offset;
  final int count;
  _Tail(this.key, this.file, this.offset, this.count);
}
