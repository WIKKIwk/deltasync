import 'package:deltasync/deltasync.dart';
import 'package:material_ui/material_ui.dart';

void main() {
  const endpoint = String.fromEnvironment(
    'PARCEL_URL',
    defaultValue: 'ws://127.0.0.1:8099/parcels',
  );
  final client = DeltaSync(Uri.parse(endpoint));
  runApp(MaterialApp(home: ParcelQueue(views: client.watch())));
}

class ParcelQueue extends StatelessWidget {
  const ParcelQueue({super.key, required this.views});
  final Stream<DeltaView> views;

  @override
  Widget build(BuildContext context) => StreamBuilder<DeltaView>(
    stream: views,
    builder: (context, snapshot) {
      final view = snapshot.data;
      return Scaffold(
        appBar: AppBar(
          title: const Text('Parcel queue'),
          actions: [
            Padding(
              padding: const EdgeInsets.only(right: 16),
              child: Text(
                snapshot.hasError
                    ? 'Unavailable'
                    : view == null
                    ? 'Connecting…'
                    : view.live
                    ? 'Live'
                    : 'Cached',
              ),
            ),
          ],
        ),
        body: snapshot.hasError
            ? const Center(child: Text('Unable to access this queue'))
            : view == null
            ? const Center(child: CircularProgressIndicator())
            : ListView.builder(
                itemCount: view.rows.length,
                itemBuilder: (context, index) {
                  final row = view.rows[index];
                  return ListTile(
                    key: ValueKey(row['id']),
                    leading: Text('${index + 1}'),
                    title: Text(row['id'] as String),
                    trailing: Text(row['status'] as String),
                  );
                },
              ),
      );
    },
  );
}
