// Isolate native flush time from the codec, replay and row count. Each file
// receives identical, separately flushed 200-byte records for two 16 KiB pages.
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

int median(List<int> samples) {
  final sorted = [...samples]..sort();
  return sorted[sorted.length ~/ 2];
}

Future<void> main(List<String> args) async {
  const page = 16384;
  final dir = await Directory(args.single).createTemp('ds-append-');
  try {
    final results = <Map<String, Object>>[];
    for (final mode in [FileMode.append, FileMode.writeOnlyAppend]) {
      for (final size in [1602142, 4277922]) {
        for (final start in [12894, 1698, 0]) {
          final base = (size ~/ page) * page + start;
          final target = File('${dir.path}/probe');
          await target.writeAsBytes(Uint8List(base), flush: true);
          final record = 'x' * 200;
          final totals = <int>[], flushes = <int>[];
          final groups = List.generate(4, (_) => <int>[]);
          final timer = Stopwatch();
          for (var i = 0; i < 165; i++) {
            final expected = base + i * record.length;
            timer
              ..reset()
              ..start();
            final file = await target.open(mode: mode);
            try {
              if (await file.length() != expected) {
                throw StateError('wrong offset');
              }
              await file.writeString(record);
              final written = timer.elapsedMicroseconds;
              await file.flush();
              final flush = timer.elapsedMicroseconds - written;
              flushes.add(flush);
              groups[(expected % page) ~/ 4096].add(flush);
            } finally {
              await file.close();
            }
            totals.add(timer.elapsedMicroseconds);
          }
          if (await target.length() != base + 165 * 200) {
            throw StateError('incomplete file');
          }
          results.add({
            'mode': mode == FileMode.append ? 'append' : 'writeOnlyAppend',
            'base_bytes': base,
            'offset': start,
            'first21_us': median(totals.take(21).toList()),
            'first21_flush_us': median(flushes.take(21).toList()),
            'all_us': median(totals),
            'flush_by_quarter_us': groups.map(median).toList()
          });
        }
      }
    }
    print(jsonEncode(results));
  } finally {
    await dir.delete(recursive: true);
  }
}
