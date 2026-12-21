import 'dart:convert';
import 'dart:io';
import 'package:test/test.dart';

Future<Uri> startParcels() async {
  final server = await Process.start(
      Platform.environment['DELTASYNC_PARCELS_BIN'] ??
          '../target/debug/examples/parcels',
      ['0']);
  addTearDown(() async {
    server.kill();
    await server.exitCode;
  });
  server.stderr.transform(utf8.decoder).listen(stderr.write);
  final start = await server.stdout
      .transform(utf8.decoder)
      .transform(const LineSplitter())
      .first;
  final endpoint = Uri.parse(start.substring('Demo: '.length));
  expect(endpoint.host, '127.0.0.1');
  return endpoint;
}
