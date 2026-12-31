import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:flutter_test/flutter_test.dart';
import 'package:mornye/models/track.dart';
import 'package:mornye/services/online_stream_cache.dart';
import 'package:mornye/services/online_stream_server.dart';
import 'package:mornye/services/playable_media.dart';
import 'package:path/path.dart' as p;

Track _makeTrack(String id, String name) => Track(
  id: id,
  name: name,
  artistName: 'Test Artist',
  albumName: 'Test Album',
  duration: 180,
  source: 'test_ext',
);

void main() {
  late Directory tempDir;
  late OnlineStreamServer server;

  setUp(() async {
    tempDir = await Directory.systemTemp.createTemp('online_stream_cache_test_');
    server = OnlineStreamServer();
  });

  tearDown(() async {
    await server.close();
    if (await tempDir.exists()) {
      await tempDir.delete(recursive: true);
    }
  });

  test('uri helpers and playableFromTrack use mornye-stream scheme', () {
    final track = _makeTrack('tidal:12345', 'Sample Track');
    final uri = OnlineStreamCache.uriForTrack(track);

    expect(uri, startsWith('$onlineStreamScheme://'));
    expect(OnlineStreamCache.isOnlineStreamUri(uri), isTrue);
    expect(OnlineStreamCache.isOnlineStreamUri('network://host/a.flac'), isFalse);

    final cache = OnlineStreamCache(
      directory: () async => tempDir,
      cancelDownload: (_) async {},
      server: server,
    );
    final media = cache.playableFromTrack(track);

    expect(media.id, uri);
    expect(media.source, uri);
    expect(media.isNetwork, isTrue);
    expect(media.title, 'Sample Track');
    expect(media.duration, const Duration(seconds: 180));
  });

  test('resolve caches hit and deduplicates concurrent fetches', () async {
    var fetchCount = 0;
    final gate = Completer<void>();

    final cache = OnlineStreamCache(
      directory: () async => tempDir,
      cancelDownload: (_) async {},
      server: server,
    );
    cache.configureFetcher((track, itemId, outputDir) async {
      fetchCount++;
      await gate.future;
      final out = File(p.join(outputDir, 'song.flac'));
      await out.writeAsBytes(List<int>.filled(64, 1));
      return OnlineStreamFetchResult(filePath: out.path, format: 'flac');
    });

    final track = _makeTrack('tidal:dedup', 'Dedup Track');
    final uri = cache.playableFromTrack(track).source;

    final first = cache.resolve(uri);
    final second = cache.resolve(uri);
    await Future<void>.delayed(const Duration(milliseconds: 20));
    gate.complete();

    final paths = await Future.wait([first, second]);
    expect(paths[0], isNotNull);
    expect(paths[1], paths[0]);
    expect(fetchCount, 1);
    expect(cache.owns(paths[0]!), isTrue);

    final third = await cache.resolve(uri);
    expect(third, paths[0]);
    expect(fetchCount, 1);
    await cache.flush();
  });

  test('LRU eviction drops oldest unpinned file and preserves pinned track', () async {
    final cache = OnlineStreamCache(
      directory: () async => tempDir,
      cancelDownload: (_) async {},
      server: server,
      maxBytes: 250,
    );
    cache.configureFetcher((track, itemId, outputDir) async {
      final out = File(p.join(outputDir, '${track.id.replaceAll(':', '_')}.flac'));
      await out.writeAsBytes(List<int>.filled(100, 7));
      return OnlineStreamFetchResult(filePath: out.path, format: 'flac');
    });

    final t1 = _makeTrack('tidal:1', 'Track 1');
    final t2 = _makeTrack('tidal:2', 'Track 2');
    final t3 = _makeTrack('tidal:3', 'Track 3');
    final t4 = _makeTrack('tidal:4', 'Track 4');

    final u1 = cache.playableFromTrack(t1).source;
    final u2 = cache.playableFromTrack(t2).source;
    final u3 = cache.playableFromTrack(t3).source;
    final u4 = cache.playableFromTrack(t4).source;

    final p1 = await cache.resolve(u1, forPlayback: true);
    final p2 = await cache.resolve(u2, forPlayback: false);
    expect(await File(p1!).exists(), isTrue);
    expect(await File(p2!).exists(), isTrue);
    expect(await cache.totalSizeBytes(), 200);

    final p3 = await cache.resolve(u3, forPlayback: false);
    expect(await File(p1).exists(), isTrue);
    expect(await File(p2).exists(), isFalse);
    expect(await File(p3!).exists(), isTrue);
    expect(await cache.totalSizeBytes(), 200);

    final p4 = await cache.resolve(u4, forPlayback: true);
    expect(await File(p1).exists(), isFalse);
    expect(await File(p3).exists(), isTrue);
    expect(await File(p4!).exists(), isTrue);
    expect(await cache.totalSizeBytes(), 200);
    await cache.flush();
  });

  test('qualityTag isolates cached files for the same track', () async {
    var fetchCount = 0;
    final cache = OnlineStreamCache(
      directory: () async => tempDir,
      cancelDownload: (_) async {},
      server: server,
    );
    cache.configureFetcher((track, itemId, outputDir) async {
      fetchCount++;
      final out = File(p.join(outputDir, 'audio.flac'));
      await out.writeAsBytes(List<int>.filled(64, fetchCount));
      return OnlineStreamFetchResult(filePath: out.path, format: 'flac');
    });

    final uri = cache.playableFromTrack(_makeTrack('tidal:q', 'Quality Track')).source;

    cache.setQualityTag('fast');
    final fastPath = await cache.resolve(uri);
    expect(fastPath, isNotNull);
    expect(fastPath, contains('_fast.'));

    cache.setQualityTag('lossless');
    final losslessPath = await cache.resolve(uri);
    expect(losslessPath, isNotNull);
    expect(losslessPath, contains('_lossless.'));
    expect(losslessPath, isNot(fastPath));
    expect(fetchCount, 2);
    await cache.flush();
  });

  test('progressive playback returns loopback URL before download finishes', () async {
    final finishGate = Completer<void>();
    final cache = OnlineStreamCache(
      directory: () async => tempDir,
      cancelDownload: (_) async {},
      server: server,
      progressiveThresholdBytes: 64,
      progressivePollInterval: const Duration(milliseconds: 20),
    );
    cache.configureFetcher((track, itemId, outputDir) async {
      final partial = File(p.join(outputDir, 'stream.flac.partial'));
      final head = Uint8List(128);
      head.setRange(0, 4, [0x66, 0x4C, 0x61, 0x43]); // fLaC
      await partial.writeAsBytes(head, flush: true);

      await finishGate.future;
      final tail = Uint8List.fromList(List<int>.filled(64, 9));
      await partial.writeAsBytes(tail, mode: FileMode.append, flush: true);
      final done = p.join(outputDir, 'stream.flac');
      await partial.rename(done);
      return OnlineStreamFetchResult(filePath: done, format: 'flac');
    });

    final uri = cache.playableFromTrack(_makeTrack('tidal:prog', 'Prog Track')).source;
    final resolvedUrl = await cache
        .resolve(uri, forPlayback: true)
        .timeout(const Duration(seconds: 3));
    expect(resolvedUrl, isNotNull);
    expect(resolvedUrl, startsWith('http://127.0.0.1:'));

    // Start consuming while download is still open.
    final client = HttpClient();
    addTearDown(client.close);
    final req = await client.getUrl(Uri.parse(resolvedUrl!));
    final res = await req.close();
    final bytesFuture = res.fold<List<int>>(
      <int>[],
      (acc, data) => acc..addAll(data),
    );

    await Future<void>.delayed(const Duration(milliseconds: 60));
    finishGate.complete();

    final received = await bytesFuture.timeout(const Duration(seconds: 5));
    expect(received.length, 192);
    expect(received.sublist(0, 4), [0x66, 0x4C, 0x61, 0x43]);
    expect(received.last, 9);
    await cache.flush();
  });

  test('prefetch starts two tracks concurrently', () async {
    final bothStarted = Completer<void>();
    final release = Completer<void>();
    var active = 0;
    var maxConcurrent = 0;

    final cache = OnlineStreamCache(
      directory: () async => tempDir,
      cancelDownload: (_) async {},
      server: server,
    );
    cache.configureFetcher((track, itemId, outputDir) async {
      active++;
      if (active > maxConcurrent) maxConcurrent = active;
      if (active == 2 && !bothStarted.isCompleted) bothStarted.complete();
      await release.future;
      final out = File(p.join(outputDir, '${track.id.replaceAll(':', '_')}.flac'));
      await out.writeAsBytes(List<int>.filled(32, 1));
      active--;
      return OnlineStreamFetchResult(filePath: out.path, format: 'flac');
    });

    final u1 = cache.playableFromTrack(_makeTrack('tidal:p1', 'P1')).source;
    final u2 = cache.playableFromTrack(_makeTrack('tidal:p2', 'P2')).source;
    final u3 = cache.playableFromTrack(_makeTrack('tidal:p3', 'P3')).source;

    cache.prefetch([u1, u2, u3]);
    await bothStarted.future.timeout(const Duration(seconds: 3));
    expect(maxConcurrent, 2);

    release.complete();
    await Future<void>.delayed(const Duration(milliseconds: 150));
    await cache.flush();
  });

  test('clear removes cached files and resets totalSizeBytes to zero', () async {
    final cache = OnlineStreamCache(
      directory: () async => tempDir,
      cancelDownload: (_) async {},
      server: server,
    );
    cache.configureFetcher((track, itemId, outputDir) async {
      final out = File(p.join(outputDir, 'clear.flac'));
      await out.writeAsBytes(List<int>.filled(128, 3));
      return OnlineStreamFetchResult(filePath: out.path, format: 'flac');
    });

    final uri = cache.playableFromTrack(_makeTrack('tidal:99', 'Clear Me')).source;
    final filePath = await cache.resolve(uri);
    expect(filePath, isNotNull);
    expect(await cache.totalSizeBytes(), 128);

    await cache.clear();
    expect(await cache.totalSizeBytes(), 0);
    expect(await File(filePath!).exists(), isFalse);
  });
}
