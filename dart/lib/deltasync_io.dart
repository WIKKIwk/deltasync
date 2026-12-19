import 'dart:convert';
import 'dart:io';
import 'deltasync.dart';

/// Use an app-private directory. Data is stored as plaintext.
class FileSnapshotStore implements AppendSnapshotStore {
  final Directory directory;
  FileSnapshotStore(this.directory);
  File _file(String key) {
    if (!RegExp(r'^[0-9a-f]{64}$').hasMatch(key)) {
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
    final temp = await directory.createTemp('.pending-');
    try {
      final file =
          await File('${temp.path}/view').writeAsString(value, flush: true);
      await file.rename(target.path);
    } finally {
      await temp.delete(recursive: true);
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
    if (await file.exists()) await file.delete();
  }
}
