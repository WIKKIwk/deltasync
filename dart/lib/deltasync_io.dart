import 'dart:convert';
import 'dart:io';
import 'src/cache.dart' show JournalLayout;

/// Use an app-private directory. Data is stored as plaintext.
class FileSnapshotStore implements JournalLayout {
  static final _validKey = RegExp(r'^[0-9a-f]{64}$');

  // Start the journal on a fresh VM page on Apple silicon. Keep other
  // platforms and small checkpoints byte-for-byte compatible.
  @override
  int get journalAlignment => Platform.isMacOS || Platform.isIOS ? 16384 : 1;

  final Directory directory;
  FileSnapshotStore(this.directory);
  File _file(String key) {
    if (!_validKey.hasMatch(key)) {
      throw ArgumentError('Bad key');
    }
    return File('${directory.path}/$key.snapshot');
  }

  @override
  Future<String?> read(String key) async {
    final file = _file(key);
    if (!await file.exists()) return null;
    // A power loss may split a UTF-8 code point in the last journal entry.
    // Each record is independently checksummed before use.
    return utf8.decode(await file.readAsBytes(), allowMalformed: true);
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
    } catch (_) {
      await _delete(temp);
      rethrow;
    }
  }

  @override
  Future<void> append(String key, String value, int expectedBytes) async {
    final target = _file(key);
    final file = await target.open(mode: FileMode.append);
    try {
      if (await file.length() != expectedBytes) {
        throw StateError('DeltaSync cache length changed');
      }
      await file.writeString(value);
      await file.flush();
    } finally {
      await file.close();
    }
  }

  @override
  Future<void> remove(String key) async {
    final file = _file(key);
    await Future.wait([_delete(file), _delete(File('${file.path}.pending'))]);
  }

  Future<void> _delete(File file) async {
    try {
      await file.delete();
    } on PathNotFoundException {
      // Empty caches and retries are successful. Other errors must surface.
    }
  }
}
