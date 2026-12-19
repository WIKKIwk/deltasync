import 'dart:async';

import 'package:deltasync/deltasync.dart';
import 'package:material_ui/material_ui.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:parcel_queue/main.dart';

void main() {
  testWidgets('cached queue becomes live and applies a reorder', (
    tester,
  ) async {
    final stream = StreamController<DeltaView>();
    final base = DeltaView.decode(
      '{"v":1,"cursor":{"epoch":[1,2,3,4],"rev":0},"rows":[{"id":"A","status":"queued"},{"id":"B","status":"queued"}]}',
    );
    await tester.pumpWidget(
      MaterialApp(home: ParcelQueue(views: stream.stream)),
    );
    stream.add(base.disconnected());
    await tester.pump();
    expect(find.text('Cached'), findsOneWidget);
    expect(
      tester.getTopLeft(find.text('A')).dy,
      lessThan(tester.getTopLeft(find.text('B')).dy),
    );
    stream.add(
      DeltaView.decode(
        '{"v":1,"base":0,"cursor":{"epoch":[1,2,3,4],"rev":1},"changes":[{"order":["B","A"],"set":{"B":{"status":"loading"}}}]}',
        previous: base,
      ),
    );
    await tester.pump();
    expect(find.text('Live'), findsOneWidget);
    expect(find.text('loading'), findsOneWidget);
    expect(
      tester.getTopLeft(find.text('B')).dy,
      lessThan(tester.getTopLeft(find.text('A')).dy),
    );
    await stream.close();
  });
}
