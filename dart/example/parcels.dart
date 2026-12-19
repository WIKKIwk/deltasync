import 'dart:io';
import 'package:deltasync/deltasync.dart';
import 'package:deltasync/deltasync_io.dart';

Future<void> main() async {
  final client = DeltaSync(Uri.parse('ws://127.0.0.1:8099/parcels'),
      cache: ViewCache(FileSnapshotStore(Directory('.dart_tool/parcels')),
          scope: 'demo'),
      onError: (error) => stderr.writeln(error));
  try {
    await for (final view in client.watch().take(5)) {
      final first = view.rows.first;
      print(
          '${view.live ? "live" : "cached"} #${view.revision}  ${first["id"]}  ${first["status"]}');
    }
  } finally {
    await client.close();
  }
}
