import 'dart:io';
import 'deltasync.dart';

/// Use an app-private directory. Data is stored as plaintext.
class FileSnapshotStore implements SnapshotStore {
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
    return await file.exists() ? await file.readAsString() : null;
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
  Future<void> remove(String key) async {
    final file = _file(key);
    if (await file.exists()) await file.delete();
  }
}
