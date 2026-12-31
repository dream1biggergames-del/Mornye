import 'dart:io';

import 'package:flutter_riverpod/flutter_riverpod.dart';
import 'package:material_ui/material_ui.dart';
import 'package:mornye/l10n/l10n.dart';
import 'package:mornye/models/download_result.dart';
import 'package:mornye/models/track.dart';
import 'package:mornye/providers/extension_provider.dart';
import 'package:mornye/providers/online_stream_settings_provider.dart';
import 'package:mornye/providers/playback_provider.dart';
import 'package:mornye/providers/settings_provider.dart';
import 'package:mornye/services/download_file_finalizer.dart';
import 'package:mornye/services/download_metadata_resolver.dart';
import 'package:mornye/services/download_request_payload.dart';
import 'package:mornye/services/ffmpeg_decryption.dart';
import 'package:mornye/services/ffmpeg_probe.dart';
import 'package:mornye/services/online_stream_cache.dart';
import 'package:mornye/services/platform_bridge.dart';
import 'package:mornye/utils/logger.dart';
import 'package:mornye/widgets/app_snack_bar.dart';

final _log = AppLogger('OnlinePlayback');

bool _fetcherBound = false;

String _knownProviderTrackId(Track track, String provider) {
  final normalizedProvider = provider.trim().toLowerCase();
  final normalizedSource = track.source?.trim().toLowerCase() ?? '';
  final rawId = track.id.trim();
  if (rawId.isEmpty) return '';

  if (normalizedSource == normalizedProvider && normalizedSource.isNotEmpty) {
    final separator = rawId.indexOf(':');
    return separator >= 0 && separator + 1 < rawId.length
        ? rawId.substring(separator + 1)
        : rawId;
  }

  final separator = rawId.indexOf(':');
  if (separator > 0 &&
      rawId.substring(0, separator).toLowerCase() == normalizedProvider) {
    return rawId.substring(separator + 1);
  }
  return '';
}

bool _replacesLegacyProvider(
  ExtensionState extensionState,
  String service,
  String legacyProviderId,
) {
  final normalizedProvider = service.trim().toLowerCase();
  final normalizedLegacy = legacyProviderId.trim().toLowerCase();
  if (normalizedProvider.isEmpty || normalizedLegacy.isEmpty) return false;
  if (normalizedProvider == normalizedLegacy) return true;
  final extension = extensionState.extensions
      .where((ext) => ext.enabled && ext.hasDownloadProvider)
      .where((ext) => ext.id.toLowerCase() == normalizedProvider)
      .firstOrNull;
  return extension?.replacesBuiltInProviders.contains(normalizedLegacy) ??
      false;
}

String _resolveEffectiveStreamQuality(
  OnlineStreamSettings streamSettings,
  ExtensionState extensionState,
  String service,
  String fallbackQuality,
) {
  final override = streamSettings.qualityForProvider(service);
  if (override != null) return override;
  final selection = extensionState.queuedDownloadSelection(
    service,
    autoFallback: false,
    fallbackIds: null,
    savedQuality: fallbackQuality,
  );
  return selection?.quality ?? fallbackQuality;
}

String buildOnlineStreamCacheTag(String service, String quality) {
  final normalizedService = service.trim().toLowerCase();
  final normalizedQuality = quality.trim().toLowerCase();
  if (normalizedService.isEmpty && normalizedQuality.isEmpty) return 'default';
  final raw = '${normalizedService}_$normalizedQuality';
  return raw.replaceAll(RegExp(r'[^a-z0-9_-]'), '_');
}

/// Keeps [OnlineStreamCache.instance]'s quality tag in sync with the active
/// download extension and the user's per-extension streaming quality override.
void syncOnlineStreamCacheQualityTag({
  required OnlineStreamSettings streamSettings,
  required ExtensionState extensionState,
  required String defaultService,
  required String defaultQuality,
}) {
  final service = resolveEffectiveDownloadService(
    defaultService,
    extensionState,
  );
  if (service.isEmpty) return;
  final quality = _resolveEffectiveStreamQuality(
    streamSettings,
    extensionState,
    service,
    defaultQuality,
  );
  OnlineStreamCache.instance.setQualityTag(
    buildOnlineStreamCacheTag(service, quality),
  );
}

String _determineOutputExt(
  ExtensionState extensionState,
  String quality,
  String service,
) {
  final normalizedService = service.trim().toLowerCase();
  final preferred = extensionState.extensions
      .where((ext) => ext.enabled && ext.hasDownloadProvider)
      .where(
        (ext) =>
            ext.id.toLowerCase() == normalizedService ||
            ext.replacesBuiltInProviders.contains(normalizedService),
      )
      .map(
        (ext) => ext.preferredDownloadOutputExtension?.trim().toLowerCase() ?? '',
      )
      .where((ext) => ext.isNotEmpty)
      .firstOrNull;
  if (preferred != null) {
    return preferred.startsWith('.') ? preferred : '.$preferred';
  }
  if (_replacesLegacyProvider(extensionState, service, 'tidal') &&
      quality == 'HIGH') {
    return '.m4a';
  }
  final q = quality.toLowerCase();
  if (q == 'alac' || q.startsWith('aac')) return '.m4a';
  if (q.startsWith('opus')) return '.opus';
  if (q.startsWith('mp3')) return '.mp3';
  return '.flac';
}

bool _shouldRequestContainerConversion(
  ExtensionState extensionState,
  String service,
  String outputExt,
) {
  if (outputExt.trim().toLowerCase() != '.flac') return false;
  final normalizedService = service.trim().toLowerCase();
  if (normalizedService.isEmpty) return false;
  return extensionState.extensions.any(
    (ext) =>
        ext.enabled &&
        ext.hasDownloadProvider &&
        (ext.id.toLowerCase() == normalizedService ||
            ext.replacesBuiltInProviders.contains(normalizedService)) &&
        ext.requiresNativeContainerConversion,
  );
}

final _streamFinalizer = DownloadFileFinalizer(
  decryptFile: FFmpegDecryption.decrypt,
  probeCodec: FFmpegProbe.audioCodec,
  repairAc4: (path, source) async {
    await PlatformBridge.ensureAC4Config(path, source);
  },
  convertAudio:
      ({
        required inputPath,
        required targetFormat,
        required bitrate,
        required deleteOriginal,
        required losslessQuality,
        required losslessProcessing,
      }) async => null,
  replaceSafFile:
      ({
        required uri,
        required treeUri,
        required relativeDir,
        required op,
        avoidOverwrite = false,
        onPublishedFileName,
      }) async => null,
  warn: _log.w,
  info: _log.i,
);

/// Wires [OnlineStreamCache] to download catalog tracks through the user's
/// enabled extensions without adding them to download history or library.
void bindOnlineStreamFetcher(ProviderContainer container) {
  final settings = container.read(settingsProvider);
  final streamSettings = container.read(onlineStreamSettingsProvider);
  final extensionState = container.read(extensionProvider);
  syncOnlineStreamCacheQualityTag(
    streamSettings: streamSettings,
    extensionState: extensionState,
    defaultService: settings.defaultService,
    defaultQuality: settings.audioQuality,
  );

  if (_fetcherBound) return;
  _fetcherBound = true;

  void resync() {
    final s = container.read(settingsProvider);
    final os = container.read(onlineStreamSettingsProvider);
    final ext = container.read(extensionProvider);
    syncOnlineStreamCacheQualityTag(
      streamSettings: os,
      extensionState: ext,
      defaultService: s.defaultService,
      defaultQuality: s.audioQuality,
    );
  }

  container.listen(onlineStreamSettingsProvider, (_, _) => resync());
  container.listen(extensionProvider, (_, _) => resync());
  container.listen(
    settingsProvider.select((s) => (s.defaultService, s.audioQuality)),
    (_, _) => resync(),
  );

  OnlineStreamCache.instance.configureFetcher((track, itemId, outputDir) async {
    final settings = container.read(settingsProvider);
    final streamSettings = container.read(onlineStreamSettingsProvider);
    final extensionState = container.read(extensionProvider);

    final selection = extensionState.queuedDownloadSelection(
      settings.defaultService,
      autoFallback: settings.autoFallback,
      fallbackIds: settings.downloadFallbackExtensionIds,
      savedQuality: settings.audioQuality,
    );
    final service =
        selection?.service ??
        resolveEffectiveDownloadService(
          settings.defaultService,
          extensionState,
        );
    final baseQuality = selection?.quality ?? settings.audioQuality;
    if (service.isEmpty) {
      _log.w('Cannot stream "${track.name}": no download extension available');
      return null;
    }

    final quality = _resolveEffectiveStreamQuality(
      streamSettings,
      extensionState,
      service,
      baseQuality,
    );

    final useExtensions =
        settings.useExtensionProviders &&
        extensionState.extensions.any((e) => e.enabled);

    final outputExt = _determineOutputExt(extensionState, quality, service);
    final resolvedAlbumArtist =
        DownloadMetadataResolver.albumArtistForMetadata(track, settings);

    String payloadSpotifyId = track.id;
    String payloadQobuzId = '';
    String payloadTidalId = '';
    if (track.id.startsWith('qobuz:')) {
      payloadQobuzId = track.id.substring(6);
      if (_replacesLegacyProvider(extensionState, service, 'qobuz')) {
        payloadSpotifyId = '';
      }
    }
    if (track.id.startsWith('tidal:')) {
      payloadTidalId = track.id.substring(6);
      if (_replacesLegacyProvider(extensionState, service, 'tidal')) {
        payloadSpotifyId = '';
      }
    }

    // Post-processing hooks are intentionally skipped for temporary streams
    // to minimize playback startup latency.
    final payload = DownloadRequestPayload(
      isrc: track.isrc ?? '',
      service: service,
      downloadProvider: service,
      providerTrackId: _knownProviderTrackId(track, service),
      spotifyId: payloadSpotifyId,
      trackName: track.name,
      artistName: track.artistName,
      albumName: track.albumName,
      albumArtist: resolvedAlbumArtist ?? '',
      outputDir: outputDir,
      filenameFormat: '{artist} - {title}',
      quality: quality,
      embedMetadata: false,
      embedLyrics: false,
      embedReplayGain: false,
      postProcessingEnabled: false,
      autoConvertDownloads: false,
      trackNumber: (track.trackNumber != null && track.trackNumber! > 0)
          ? track.trackNumber!
          : 0,
      discNumber: (track.discNumber != null && track.discNumber! > 0)
          ? track.discNumber!
          : 0,
      totalTracks: track.totalTracks ?? 0,
      totalDiscs: track.totalDiscs ?? 0,
      releaseDate: track.releaseDate ?? '',
      itemId: itemId,
      durationMs: track.duration * 1000,
      source: track.source ?? '',
      genre: track.genre ?? '',
      label: track.label ?? '',
      copyright: track.copyright ?? '',
      composer: track.composer ?? '',
      comment: track.comment ?? '',
      explicit: track.explicit == true,
      albumType: track.albumType ?? '',
      upc: track.upc ?? '',
      tidalId: payloadTidalId,
      qobuzId: payloadQobuzId,
      deezerId: track.deezerId ?? '',
      useExtensions: useExtensions,
      useFallback: settings.autoFallback,
      outputExt: outputExt,
      requiresContainerConversion: _shouldRequestContainerConversion(
        extensionState,
        service,
        outputExt,
      ),
      songLinkRegion: settings.songLinkRegion,
    );

    final scopeToken = await PlatformBridge.acquireDownloadDirectory(outputDir);
    try {
      final rawResult = await PlatformBridge.downloadByStrategy(
        payload: payload,
        useExtensions: useExtensions,
        useFallback: settings.autoFallback,
      );
      final result = DownloadResult.fromMap(rawResult);
      final rawPath = result.filePath;
      if (!result.success || rawPath == null || rawPath.isEmpty) {
        _log.w(
          'Online stream download failed for "${track.name}": '
          '${result['error'] ?? result['message'] ?? 'unknown error'}',
        );
        return null;
      }

      var finalPath = rawPath;
      if (result.decryption != null) {
        final outcome = await _streamFinalizer.decrypt(
          result: result,
          filePath: finalPath,
          useSaf: false,
          relativeDir: '',
          baseName: 'stream',
          extensionFallback: outputExt,
          repairContainer: true,
        );
        if (outcome.path == null || outcome.path!.isEmpty) {
          _log.w('Online stream decryption failed for "${track.name}"');
          return null;
        }
        finalPath = outcome.path!;
      }

      if (!await File(finalPath).exists()) return null;
      return OnlineStreamFetchResult(
        filePath: finalPath,
        format: result.reportedFormat,
        bitDepth: result.actualBitDepth,
        sampleRate: result.actualSampleRate,
        bitrate: result.bitrateKbps,
      );
    } finally {
      try {
        await PlatformBridge.releaseDownloadDirectory(scopeToken);
      } catch (error) {
        _log.w('Failed to release stream staging directory scope: $error');
      }
    }
  });
}

/// Silently starts prefetching the first track of an opened album or playlist
/// when online streaming is enabled and a download extension is available.
void prefetchFirstOnlineTrack(WidgetRef ref, List<Track> tracks) {
  if (tracks.isEmpty) return;
  final streamSettings = ref.read(onlineStreamSettingsProvider);
  if (!streamSettings.enabled) return;
  final settings = ref.read(settingsProvider);
  if (settings.playerMode != 'internal') return;
  final extensionState = ref.read(extensionProvider);
  final service = resolveEffectiveDownloadService(
    settings.defaultService,
    extensionState,
  );
  if (service.isEmpty) return;

  syncOnlineStreamCacheQualityTag(
    streamSettings: streamSettings,
    extensionState: extensionState,
    defaultService: settings.defaultService,
    defaultQuality: settings.audioQuality,
  );

  final first = tracks.first;
  final cache = OnlineStreamCache.instance;
  cache.registerTracks([first]);
  cache.prefetch([OnlineStreamCache.uriForTrack(first)]);
}

/// Plays [track] (and optional [queue]) online through [OnlineStreamCache]
/// using the user's enabled download extensions.
Future<bool> playOnlineStream(
  BuildContext context,
  WidgetRef ref,
  Track track, {
  List<Track>? queue,
  int queueIndex = 0,
  bool announceErrors = false,
}) async {
  final settings = ref.read(settingsProvider);
  if (settings.playerMode != 'internal') {
    if (announceErrors && context.mounted) {
      showAppSnackBar(
        context,
        content: Text(context.l10n.onlineStreamRequiresBuiltInPlayer),
      );
    }
    return false;
  }

  final extensionState = ref.read(extensionProvider);
  final service = resolveEffectiveDownloadService(
    settings.defaultService,
    extensionState,
  );
  if (service.isEmpty) {
    if (context.mounted) {
      showAppSnackBar(
        context,
        content: Text(context.l10n.onlineStreamNoProvider),
      );
    }
    return false;
  }

  syncOnlineStreamCacheQualityTag(
    streamSettings: ref.read(onlineStreamSettingsProvider),
    extensionState: extensionState,
    defaultService: settings.defaultService,
    defaultQuality: settings.audioQuality,
  );

  final cache = OnlineStreamCache.instance;
  final hasQueue = queue != null && queue.isNotEmpty;
  final items = hasQueue
      ? queue.map(cache.playableFromTrack).toList(growable: false)
      : [cache.playableFromTrack(track)];
  var startIndex = 0;
  if (hasQueue) {
    if (queueIndex >= 0 &&
        queueIndex < queue.length &&
        queue[queueIndex].id == track.id) {
      startIndex = queueIndex;
    } else {
      final matched = queue.indexWhere((t) => t.id == track.id);
      startIndex = matched >= 0 ? matched : 0;
    }
  }

  await ref
      .read(playbackProvider.notifier)
      .playMediaQueue(items, startIndex: startIndex, externalPath: '');
  return true;
}
