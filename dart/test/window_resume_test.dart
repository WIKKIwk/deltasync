import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:deltasync/deltasync.dart';
import 'package:test/test.dart';

void main() {
  for (final mode in ['selected', 'ignored', 'rejected']) {
    test('two warm windows resume with protocol offer $mode', () async {
      final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      final incoming = StreamIterator(server);
      final windows = DeltaWindows(
          Uri.parse('ws://127.0.0.1:${server.port}/windows'),
          retryDelay: (_) => Duration.zero);
      final peers = <WebSocket>[];
      addTearDown(() async {
        await windows.close();
        for (final socket in peers) {
          await socket.close();
        }
        await incoming.cancel();
        await server.close(force: true);
      });

      Future<WebSocket> accept() async {
        expect(await incoming.moveNext(), isTrue);
        if (mode == 'rejected') {
          expect(
              incoming.current.headers.value('sec-websocket-protocol'), isNull);
        }
        final socket = await WebSocketTransformer.upgrade(incoming.current,
            protocolSelector: mode == 'selected'
                ? (offered) =>
                    offered.singleWhere((p) => p == 'deltasync.resume.v1')
                : null);
        peers.add(socket);
        return socket;
      }

      final left = StreamIterator(windows.watch('left'));
      final right = StreamIterator(windows.watch('right'));
      final first = Future.wait([left.moveNext(), right.moveNext()]);
      final initial = await accept();
      final messages = StreamIterator(initial);
      for (var i = 1; i <= 2; i++) {
        expect(await messages.moveNext(), isTrue);
        final msg = jsonDecode(messages.current as String) as Map;
        expect(msg['op'], 'open');
        final snapshot = jsonEncode({
          'v': 1,
          'cursor': {
            'epoch': [0, 0, 0, i],
            'rev': i
          },
          'rows': [
            {'id': 'a', 'n': i}
          ]
        });
        initial.add('${msg["id"]}\n$snapshot');
      }
      expect(await first, [true, true]);
      // Reopen both warm views with the same DeltaWindows instance.
      await left.cancel();
      await right.cancel();
      while (await messages.moveNext()) {}
      final a = StreamIterator(windows.watch('left'));
      final b = StreamIterator(windows.watch('right'));
      await Future.wait([a.moveNext(), b.moveNext()]);
      if (mode == 'rejected') {
        expect(await incoming.moveNext(), isTrue);
        final request = incoming.current;
        expect(request.headers.value('sec-websocket-protocol'),
            'deltasync.resume.v1');
        request.response.statusCode = HttpStatus.badRequest;
        await request.response.close();
      }
      final retry = await accept();
      final resumed = StreamIterator(retry);
      expect(await resumed.moveNext(), isTrue);
      final data = jsonDecode(resumed.current as String);
      if (mode == 'selected') {
        expect(data, [
          [
            3,
            'left',
            [0, 0, 0, 1],
            1,
            true
          ],
          [
            4,
            'right',
            [0, 0, 0, 2],
            2,
            true
          ]
        ]);
      } else {
        expect((data as Map)['window'], 'left');
        expect(data['cursor']['rev'], 1);
        expect(await resumed.moveNext(), isTrue);
        final second = jsonDecode(resumed.current as String);
        expect(second['window'], 'right');
        expect(second['cursor']['rev'], 2);
      }
      for (final i in [2, 1]) {
        final body = jsonEncode({
          'v': 1,
          'cursor': {
            'epoch': [0, 0, 0, i],
            'rev': i
          },
          'base': i,
          'changes': []
        });
        final id = i + (mode == 'rejected' ? 4 : 2);
        retry.add('$id\n$body');
      }
      expect(await Future.wait([a.moveNext(), b.moveNext()]), [true, true]);
      expect(a.current.live && b.current.live, isTrue);
      expect([a.current.revision, b.current.revision], [1, 2]);
      await a.cancel();
      await b.cancel();
      while (await resumed.moveNext()) {}
    }, timeout: const Timeout(Duration(seconds: 8)));
  }
}
