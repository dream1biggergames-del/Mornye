import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:crypto/crypto.dart';
import 'package:path/path.dart' as p;
import 'package:path_provider/path_provider.dart';
import 'package:mornye/models/track.dart';
import 'package:mornye/services/online_stream_server.dart';
import 'package:mornye/services/playable_media.dart';
import 'package:mornye/services/platform_bridge.dart';
import 'package:mornye/utils/logger.dart';

final _log = AppLogger('OnlineStreamCache');

/// Result of fetching a catalog track into a temporary staging folder.
class OnlineStreamFetchResult {
  const OnlineStreamFetchResult({
    required this.filePath,
    this.format,
    this.bitDepth,
    this.sampleRate,
    this.bitrate,
  });

  final String filePath;
  final String? format;
  final int? bitDepth;
  final int? sampleRate;
  final int? bitrate;
}

typedef OnlineStreamFetcher =
    Future<OnlineStreamFetchResult?> Function(
      Track track,
      String itemId,
      String outputDir,
    );

class _CacheEntry {
  _CacheEntry({required this.file, required this.size});

  final String file;
  final int size;

  Map<String, Object?> toJson() => {'file': file, 'size': size};
}

class _ActiveJob {
  _ActiveJob({
    required this.uri,
    required this.cacheKey,
    required this.qualityTag,
    required this.itemId,
    required this.stagingDir,
    required this.isPlayback,
    required this.readyCompleter,
    required this.fullCompleter,
  });

  final String uri;
  final String cacheKey;
  final String qualityTag;
  final String itemId;
  final String stagingDir;
  bool isPlayback;
  final Completer<String?> readyCompleter;
  final Completer<String?> fullCompleter;
  OnlineStreamSession? progressiveSession;
  bool watchingProgressive = false;
  bool cancelled = false;
  bool finished = false;
}

/// Temporary LRU audio cache for streaming catalog tracks from installed
/// extensions without saving them into the user's permanent library.
///
/// Tracks are referenced inside the player queue by `mornye-stream://<key>`
/// URIs. On foreground playback, a lightweight watcher serves sequentially
/// streamable `.partial` files (FLAC / MP3 / Ogg) over a loopback HTTP
/// server as soon as [progressiveThresholdBytes] arrive, while the download
/// finishes and promotes atomically into the LRU cache. Upcoming tracks are
/// prefetched in parallel once the current track has started playing.
class OnlineStreamCache {
  OnlineStreamCache({
    Future<Directory> Function()? directory,
    Future<void> Function(String itemId)? cancelDownload,
    OnlineStreamServer? server,
    int maxBytes = defaultMaxBytes,
    this.maxFiles = 500,
    this.progressiveThresholdBytes = defaultProgressiveThresholdBytes,
    this.progressivePollInterval = const Duration(milliseconds: 80),
  }) : _directory = directory ?? _defaultDirectory,
       _cancelDownload = cancelDownload ?? PlatformBridge.cancelDownload,
       _server = server ?? OnlineStreamServer.instance,
       _maxBytes = maxBytes;

  static const int defaultMaxBytes = 1024 * 1024 * 1024; // 1 GB
  static const int defaultProgressiveThresholdBytes = 192 * 1024; // 192 KB
  static const int _maxStoredTracks = 500;
  static const int _maxPrefetchAhead = 3;
  static const int _maxConcurrentPrefetches = 2;
  static const String _indexName = 'index.json';
  static const String _stagingDirName = '_staging';

  static final OnlineStreamCache instance = OnlineStreamCache();

  final Future<Directory> Function() _directory;
  final Future<void> Function(String itemId) _cancelDownload;
  final OnlineStreamServer _server;
  final int maxFiles;
  final int progressiveThresholdBytes;
  final Duration progressivePollInterval;

  int _maxBytes;
  String _qualityTag = 'fast';
  OnlineStreamFetcher? _fetcher;

  /// Cached audio entries in LRU order (oldest first, most recently used last).
  final _entries = <String, _CacheEntry>{};

  /// Registered track metadata for resolving URIs (including after restarts).
  final _tracks = <String, Map<String, dynamic>>{};

  String? _root;
  Future<void>? _loading;
  Future<void> _saving = Future.value();
  int _jobCounter = 0;
  String? _currentPlaybackCacheKey;
  _ActiveJob? _playbackJob;
  final Map<String, _ActiveJob> _prefetchJobs = {};
  List<String> _prefetchWanted = const [];
  bool _pumpingPrefetch = false;

  static Future<Directory> _defaultDirectory() async => Directory(
    p.join((await getApplicationCacheDirectory()).path, 'online_stream_cache'),
  );

  static bool isOnlineStreamUri(String source) =>
      source.startsWith('$onlineStreamScheme://');

  static String trackKey(Track track) {
    final id = track.id.trim();
    final seed = id.isNotEmpty
        ? id
        : '${track.source ?? ''}|${track.isrc ?? ''}|${track.artistName}|'
              '${track.name}|${track.albumName}';
    return sha256.convert(utf8.encode(seed)).toString().substring(0, 32);
  }

  static String uriForTrack(Track track) =>
      '$onlineStreamScheme://${trackKey(track)}';

  static String _keyFromUri(String uri) =>
      uri.substring('$onlineStreamScheme://'.length);

  static String _safeExtension(String filePath, {String? format}) {
    final ext = p.extension(filePath).toLowerCase();
    if (RegExp(r'^\.[a-z0-9]{1,8}$').hasMatch(ext)) return ext;
    final fmt = format?.trim().toLowerCase() ?? '';
    if (RegExp(r'^[a-z0-9]{1,8}$').hasMatch(fmt)) return '.$fmt';
    return '.flac';
  }

  String _cacheKey(String uri, [String? tag]) => '$uri|${tag ?? _qualityTag}';

  int get maxBytes => _maxBytes;
  String get qualityTag => _qualityTag;

  void configureFetcher(OnlineStreamFetcher fetcher) {
    _fetcher = fetcher;
  }

  void setQualityTag(String tag) {
    final normalized = tag
        .trim()
        .toLowerCase()
        .replaceAll(RegExp(r'[^a-z0-9_-]'), '_');
    if (normalized.isEmpty || normalized == _qualityTag) return;
    _qualityTag = normalized;
  }

  void setMaxBytes(int bytes) {
    if (bytes <= 0) return;
    _maxBytes = bytes;
    unawaited(_evictAfterLimitChange());
  }

  Future<void> _evictAfterLimitChange() async {
    try {
      await _ensureLoaded();
      await _evictIfNeeded();
      _scheduleSave();
    } catch (error) {
      _log.w('Failed to enforce updated stream cache limit: $error');
    }
  }

  void registerTracks(Iterable<Track> tracks) {
    var changed = false;
    for (final track in tracks) {
      final uri = uriForTrack(track);
      _tracks.remove(uri);
      _tracks[uri] = track.toJson();
      changed = true;
    }
    while (_tracks.length > _maxStoredTracks) {
      _tracks.remove(_tracks.keys.first);
    }
    if (changed && _root != null) _scheduleSave();
  }

  PlayableMedia playableFromTrack(Track track) {
    registerTracks([track]);
    final uri = uriForTrack(track);
    return PlayableMedia(
      id: uri,
      source: uri,
      title: track.name,
      artist: track.artistName,
      album: track.albumName,
      albumArtist: track.albumArtist,
      trackNumber: track.trackNumber,
      discNumber: track.discNumber,
      artUri: normalizeArtUri(track.coverUrl ?? ''),
      duration: track.duration > 0 ? Duration(seconds: track.duration) : null,
      explicit: track.isExplicit,
      genre: track.genre,
    );
  }

  bool isCached(String streamUri) =>
      _entries.containsKey(_cacheKey(streamUri)) ||
      _entries.containsKey(streamUri);

  bool owns(String path) {
    final root = _root;
    return root != null && p.isWithin(root, path);
  }

  Future<void> _ensureLoaded() => _loading ??= _load();

  Future<void> _load() async {
    final dir = await _directory();
    await dir.create(recursive: true);
    _root = dir.path;

    // Remove orphaned staging folders from interrupted runs.
    final stagingDir = Directory(p.join(dir.path, _stagingDirName));
    if (await stagingDir.exists()) {
      try {
        await stagingDir.delete(recursive: true);
      } catch (error) {
        _log.w('Could not clear stale stream staging directory: $error');
      }
    }

    final indexFile = File(p.join(dir.path, _indexName));
    if (!await indexFile.exists()) return;
    try {
      final decoded = jsonDecode(await indexFile.readAsString());
      if (decoded is! Map) return;

      final rawEntries = decoded['entries'];
      if (rawEntries is Map) {
        for (final entry in rawEntries.entries) {
          final key = entry.key.toString();
          final value = entry.value;
          if (value is! Map) continue;
          final fileName = value['file']?.toString() ?? '';
          final size = (value['size'] as num?)?.toInt() ?? 0;
          if (fileName.isEmpty || size <= 0) continue;
          final file = File(p.join(dir.path, fileName));
          if (await file.exists()) {
            _entries[key] = _CacheEntry(file: fileName, size: size);
          }
        }
      }

      final rawTracks = decoded['tracks'];
      if (rawTracks is Map) {
        for (final entry in rawTracks.entries) {
          final value = entry.value;
          if (value is Map) {
            _tracks[entry.key.toString()] = Map<String, dynamic>.from(value);
          }
        }
        while (_tracks.length > _maxStoredTracks) {
          _tracks.remove(_tracks.keys.first);
        }
      }
    } catch (error) {
      _log.w('Could not load online stream cache index: $error');
    }
  }

  void _scheduleSave() {
    final root = _root;
    if (root == null) return;
    final payload = jsonEncode({
      'entries': {
        for (final entry in _entries.entries) entry.key: entry.value.toJson(),
      },
      'tracks': Map<String, Map<String, dynamic>>.from(_tracks),
    });
    _saving = _saving.then((_) async {
      try {
        final temp = File(p.join(root, '$_indexName.tmp'));
        final target = File(p.join(root, _indexName));
        await temp.writeAsString(payload, flush: true);
        if (await target.exists()) {
          await target.delete();
        }
        await temp.rename(target.path);
      } catch (error) {
        _log.w('Could not save online stream cache index: $error');
      }
    });
  }

  /// Resolves [streamUri] to a playable source: a cached local file path, a
  /// progressive loopback HTTP URL while downloading (when [forPlayback] is
  /// `true` and the partial file is sequentially streamable), or the final
  /// local file path once downloaded.
  Future<String?> resolve(String streamUri, {bool forPlayback = true}) async {
    if (!isOnlineStreamUri(streamUri)) return null;
    await _ensureLoaded();
    final root = _root!;
    final tag = _qualityTag;
    final cacheKey = _cacheKey(streamUri, tag);

    if (forPlayback) {
      _currentPlaybackCacheKey = cacheKey;
    }

    final existing = await _lookupExisting(root, cacheKey);
    if (existing != null) {
      return existing;
    }

    if (forPlayback) {
      final activePlayback = _playbackJob;
      if (activePlayback != null) {
        if (activePlayback.cacheKey == cacheKey && !activePlayback.cancelled) {
          return activePlayback.readyCompleter.future;
        }
        await _cancelJob(activePlayback);
      }

      // Promote an already-running prefetch for the same track & quality.
      final prefetch = _prefetchJobs.remove(cacheKey);
      if (prefetch != null && !prefetch.cancelled) {
        prefetch.isPlayback = true;
        _playbackJob = prefetch;
        _startProgressiveWatcher(prefetch);
        return prefetch.readyCompleter.future;
      }
    } else {
      final activePlayback = _playbackJob;
      if (activePlayback != null &&
          activePlayback.cacheKey == cacheKey &&
          !activePlayback.cancelled) {
        return activePlayback.fullCompleter.future;
      }
      final existingPrefetch = _prefetchJobs[cacheKey];
      if (existingPrefetch != null && !existingPrefetch.cancelled) {
        return existingPrefetch.fullCompleter.future;
      }
    }

    final fetcher = _fetcher;
    if (fetcher == null) {
      _log.w('No online stream fetcher configured');
      return null;
    }

    final rawTrack = _tracks[streamUri];
    if (rawTrack == null) {
      _log.w('No registered track metadata for $streamUri');
      return null;
    }

    Track track;
    try {
      track = Track.fromJson(rawTrack);
    } catch (error) {
      _log.w('Invalid cached track metadata for $streamUri: $error');
      return null;
    }

    final itemId =
        'mornye_stream_${++_jobCounter}_${_keyFromUri(streamUri)}_$tag';
    final stagingDir = p.join(root, _stagingDirName, itemId);
    final job = _ActiveJob(
      uri: streamUri,
      cacheKey: cacheKey,
      qualityTag: tag,
      itemId: itemId,
      stagingDir: stagingDir,
      isPlayback: forPlayback,
      readyCompleter: Completer<String?>(),
      fullCompleter: Completer<String?>(),
    );

    if (forPlayback) {
      _playbackJob = job;
      _startProgressiveWatcher(job);
    } else {
      _prefetchJobs[cacheKey] = job;
    }

    unawaited(_runJob(job, root, track, fetcher));
    return forPlayback ? job.readyCompleter.future : job.fullCompleter.future;
  }

  void _startProgressiveWatcher(_ActiveJob job) {
    if (job.watchingProgressive || job.finished || job.cancelled) return;
    if (job.readyCompleter.isCompleted) return;
    job.watchingProgressive = true;
    unawaited(_watchPartialForProgressive(job));
  }

  Future<void> _watchPartialForProgressive(_ActiveJob job) async {
    final stagingDir = Directory(job.stagingDir);
    while (!job.cancelled && !job.finished && !job.readyCompleter.isCompleted) {
      try {
        if (await stagingDir.exists()) {
          await for (final entity in stagingDir.list(followLinks: false)) {
            if (job.cancelled || job.finished || job.readyCompleter.isCompleted) {
              break;
            }
            if (entity is! File || !entity.path.endsWith('.partial')) continue;
            final length = await entity.length();
            if (length < progressiveThresholdBytes) continue;

            final head = await _readHeadClosed(entity.path, 32);
            if (head == null) continue;
            final contentType =
                OnlineStreamServer.detectProgressivelyStreamableContentType(
                  head,
                );
            if (contentType == null) continue;

            final session = await _server.startSession(
              partialPath: entity.path,
              contentType: contentType,
            );
            if (job.cancelled || job.finished || job.readyCompleter.isCompleted) {
              session.markFailed();
              session.dispose();
              return;
            }
            job.progressiveSession = session;
            job.readyCompleter.complete(session.url);
            // Playback has started: release bandwidth to upcoming prefetches.
            if (_prefetchWanted.isNotEmpty) {
              unawaited(_pumpPrefetch());
            }
            return;
          }
        }
      } catch (_) {}
      await Future<void>.delayed(progressivePollInterval);
    }
  }

  static Future<Uint8List?> _readHeadClosed(String path, int count) async {
    RandomAccessFile? raf;
    try {
      raf = await File(path).open(mode: FileMode.read);
      final length = await raf.length();
      if (length < count) return null;
      return await raf.read(count);
    } catch (_) {
      return null;
    } finally {
      if (raf != null) {
        try {
          await raf.close();
        } catch (_) {}
      }
    }
  }

  Future<String?> _lookupExisting(String root, String cacheKey) async {
    final entry = _entries[cacheKey];
    if (entry == null) return null;
    final file = File(p.join(root, entry.file));
    try {
      if (await file.exists() && await file.length() > 0) {
        // Touch MRU position.
        _entries
          ..remove(cacheKey)
          ..[cacheKey] = entry;
        _scheduleSave();
        return file.path;
      }
    } catch (_) {}
    _entries.remove(cacheKey);
    _scheduleSave();
    return null;
  }

  Future<void> _cancelJob(_ActiveJob job) async {
    if (job.cancelled) return;
    job.cancelled = true;
    job.progressiveSession?.markFailed();
    if (!job.readyCompleter.isCompleted) {
      job.readyCompleter.complete(null);
    }
    try {
      await _cancelDownload(job.itemId);
    } catch (error) {
      _log.w('Failed to cancel online stream job ${job.itemId}: $error');
    }
  }

  Future<void> _runJob(
    _ActiveJob job,
    String root,
    Track track,
    OnlineStreamFetcher fetcher,
  ) async {
    final stagingDir = Directory(job.stagingDir);
    String? resultPath;
    try {
      await stagingDir.create(recursive: true);
      final fetched = await fetcher(track, job.itemId, stagingDir.path);
      if (job.cancelled) return;
      if (fetched == null || fetched.filePath.isEmpty) return;

      final sourceFile = File(fetched.filePath);
      if (!await sourceFile.exists()) return;
      final size = await sourceFile.length();
      if (size <= 0) return;

      final ext = _safeExtension(fetched.filePath, format: fetched.format);
      final targetName = '${_keyFromUri(job.uri)}_${job.qualityTag}$ext';
      final targetPath = p.join(root, targetName);
      final targetFile = File(targetPath);

      if (await targetFile.exists()) {
        try {
          await targetFile.delete();
        } catch (error) {
          _log.w('Could not replace existing cached file $targetPath: $error');
        }
      }

      if (!await targetFile.exists()) {
        try {
          await sourceFile.rename(targetPath);
        } on FileSystemException {
          await sourceFile.copy(targetPath);
          try {
            await sourceFile.delete();
          } catch (_) {}
        }
      }

      _entries
        ..remove(job.cacheKey)
        ..[job.cacheKey] = _CacheEntry(file: targetName, size: size);
      job.progressiveSession?.markFinished(targetPath);
      await _evictIfNeeded();
      _scheduleSave();
      resultPath = targetPath;
    } catch (error) {
      if (!job.cancelled) {
        _log.w('Online stream fetch failed for "${track.name}": $error');
      }
    } finally {
      job.finished = true;
      if (resultPath == null) {
        job.progressiveSession?.markFailed();
      }
      if (identical(_playbackJob, job)) {
        _playbackJob = null;
      }
      _prefetchJobs.remove(job.cacheKey);

      if (await stagingDir.exists()) {
        try {
          await stagingDir.delete(recursive: true);
        } catch (_) {}
      }

      final completed = job.cancelled ? null : resultPath;
      if (!job.readyCompleter.isCompleted) {
        job.readyCompleter.complete(completed);
      }
      if (!job.fullCompleter.isCompleted) {
        job.fullCompleter.complete(completed);
      }
      if (_prefetchWanted.isNotEmpty) {
        unawaited(_pumpPrefetch());
      }
    }
  }

  /// Queues up to three upcoming tracks for parallel background prefetching.
  void prefetch(List<String> streamUris) {
    _prefetchWanted = streamUris
        .where(isOnlineStreamUri)
        .take(_maxPrefetchAhead)
        .toList(growable: false);
    if (_prefetchWanted.isNotEmpty) {
      unawaited(_pumpPrefetch());
    }
  }

  /// Stops upcoming background prefetches without interrupting foreground play.
  void cancelPrefetch() {
    _prefetchWanted = const [];
    final jobs = _prefetchJobs.values.toList(growable: false);
    _prefetchJobs.clear();
    for (final job in jobs) {
      unawaited(_cancelJob(job));
    }
  }

  Future<void> _pumpPrefetch() async {
    if (_pumpingPrefetch) return;
    _pumpingPrefetch = true;
    try {
      await _ensureLoaded();
      final root = _root!;
      while (_prefetchWanted.isNotEmpty &&
          _prefetchJobs.length < _maxConcurrentPrefetches) {
        // Give full bandwidth to the foreground track until it starts playing.
        final activePlayback = _playbackJob;
        if (activePlayback != null &&
            !activePlayback.readyCompleter.isCompleted) {
          break;
        }

        final next = _prefetchWanted.first;
        _prefetchWanted = _prefetchWanted.skip(1).toList(growable: false);
        final cacheKey = _cacheKey(next);

        if (activePlayback != null && activePlayback.cacheKey == cacheKey) {
          continue;
        }
        if (_prefetchJobs.containsKey(cacheKey)) {
          continue;
        }
        if (await _lookupExisting(root, cacheKey) != null) {
          continue;
        }
        unawaited(resolve(next, forPlayback: false));
      }
    } catch (error) {
      _log.w('Online stream prefetch failed: $error');
    } finally {
      _pumpingPrefetch = false;
    }
  }

  Future<void> _evictIfNeeded() async {
    final root = _root;
    if (root == null) return;
    var total = _entries.values.fold<int>(0, (sum, entry) => sum + entry.size);
    if (total <= _maxBytes && _entries.length <= maxFiles) return;

    final protected = <String>{
      ?_currentPlaybackCacheKey,
      ?_playbackJob?.cacheKey,
      ..._prefetchJobs.keys,
    };
    final keys = _entries.keys.toList(growable: false);
    for (final key in keys) {
      if (total <= _maxBytes && _entries.length <= maxFiles) break;
      if (protected.contains(key)) continue;
      final entry = _entries[key];
      if (entry == null) continue;
      final file = File(p.join(root, entry.file));
      try {
        if (await file.exists()) {
          await file.delete();
        }
        _entries.remove(key);
        total -= entry.size;
      } on FileSystemException catch (error) {
        // On Windows libmpv may still hold a handle on a recently played file.
        _log.d('Skipping locked cached stream file ${entry.file}: $error');
      }
    }
  }

  Future<int> totalSizeBytes() async {
    await _ensureLoaded();
    final root = _root!;
    var total = 0;
    final stale = <String>[];
    for (final entry in _entries.entries) {
      final file = File(p.join(root, entry.value.file));
      try {
        if (await file.exists()) {
          total += await file.length();
        } else {
          stale.add(entry.key);
        }
      } catch (_) {}
    }
    if (stale.isNotEmpty) {
      for (final key in stale) {
        _entries.remove(key);
      }
      _scheduleSave();
    }
    return total;
  }

  Future<void> flush() => _saving;

  Future<void> clear() async {
    cancelPrefetch();
    await _ensureLoaded();
    final root = _root!;
    final kept = <String, _CacheEntry>{};
    for (final entry in _entries.entries) {
      final file = File(p.join(root, entry.value.file));
      try {
        if (await file.exists()) {
          await file.delete();
        }
      } on FileSystemException catch (error) {
        // Keep the entry if Windows still holds an open handle to the file.
        _log.d('Could not delete locked stream cache file: $error');
        kept[entry.key] = entry.value;
      }
    }
    _entries
      ..clear()
      ..addAll(kept);
    _scheduleSave();
    await _saving;
  }
}
