import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:flutter_test/flutter_test.dart';
import 'package:mornye/services/online_stream_server.dart';
import 'package:path/path.dart' as p;

void main() {
  late Directory tempDir;
  late OnlineStreamServer server;

  setUp(() async {
    tempDir = await Directory.systemTemp.createTemp('online_stream_server_test_');
    server = OnlineStreamServer();
  });

  tearDown(() async {
    await server.close();
    if (await tempDir.exists()) {
      await tempDir.delete(recursive: true);
    }
  });

  test('detectProgressivelyStreamableContentType matches FLAC, MP3, Ogg', () {
    Uint8List header(List<int> prefix) {
      final bytes = Uint8List(32);
      bytes.setRange(0, prefix.length, prefix);
      return bytes;
    }

    expect(
      OnlineStreamServer.detectProgressivelyStreamableContentType(
        header([0x66, 0x4C, 0x61, 0x43]), // fLaC
      ),
      'audio/flac',
    );
    expect(
      OnlineStreamServer.detectProgressivelyStreamableContentType(
        header([0x49, 0x44, 0x33]), // ID3
      ),
      'audio/mpeg',
    );
    expect(
      OnlineStreamServer.detectProgressivelyStreamableContentType(
        header([0xFF, 0xFB, 0x90, 0x00]), // MPEG sync
      ),
      'audio/mpeg',
    );
    expect(
      OnlineStreamServer.detectProgressivelyStreamableContentType(
        header([0x4F, 0x67, 0x67, 0x53]), // OggS
      ),
      'audio/ogg',
    );
    expect(
      OnlineStreamServer.detectProgressivelyStreamableContentType(
        header([0x00, 0x00, 0x00, 0x20, 0x66, 0x74, 0x79, 0x70]), // MP4 ftyp
      ),
      isNull,
    );
    expect(
      OnlineStreamServer.detectProgressivelyStreamableContentType(
        Uint8List(8),
      ),
      isNull,
    );
  });

  test(
    'progressive GET streams growing partial file and allows rename on Windows',
    () async {
      final partialPath = p.join(tempDir.path, 'track.flac.partial');
      final finalPath = p.join(tempDir.path, 'track.flac');

      final chunk1 = Uint8List.fromList([
        0x66, 0x4C, 0x61, 0x43, // fLaC
        ...List<int>.filled(1020, 1),
      ]);
      final chunk2 = Uint8List.fromList(List<int>.filled(1024, 2));
      final chunk3 = Uint8List.fromList(List<int>.filled(1024, 3));
      final expected = <int>[...chunk1, ...chunk2, ...chunk3];

      await File(partialPath).writeAsBytes(chunk1, flush: true);

      final session = await server.startSession(
        partialPath: partialPath,
        contentType: 'audio/flac',
      );

      final client = HttpClient();
      addTearDown(client.close);

      final request = await client.getUrl(Uri.parse(session.url));
      final response = await request.close();
      expect(response.statusCode, HttpStatus.ok);
      expect(response.headers.contentType?.mimeType, 'audio/flac');

      final received = <int>[];
      final done = Completer<void>();
      response.listen(
        received.addAll,
        onDone: done.complete,
        onError: done.completeError,
      );

      await Future<void>.delayed(const Duration(milliseconds: 90));
      await File(partialPath).writeAsBytes(chunk2, mode: FileMode.append, flush: true);
      await Future<void>.delayed(const Duration(milliseconds: 90));
      await File(partialPath).writeAsBytes(chunk3, mode: FileMode.append, flush: true);

      // Rename must succeed on Windows without sharing violation.
      await File(partialPath).rename(finalPath);
      session.markFinished(finalPath);

      await done.future.timeout(const Duration(seconds: 5));
      expect(received, expected);

      // Range request against completed session must return 206 Partial Content.
      final rangeReq = await client.getUrl(Uri.parse(session.url));
      rangeReq.headers.set(HttpHeaders.rangeHeader, 'bytes=10-19');
      final rangeRes = await rangeReq.close();
      expect(rangeRes.statusCode, HttpStatus.partialContent);
      final rangeBytes = await rangeRes.fold<List<int>>(
        <int>[],
        (acc, data) => acc..addAll(data),
      );
      expect(rangeBytes, expected.sublist(10, 20));
    },
  );
}
