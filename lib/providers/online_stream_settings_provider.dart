import 'dart:async';
import 'dart:convert';

import 'package:flutter_riverpod/flutter_riverpod.dart';
import 'package:shared_preferences/shared_preferences.dart';
import 'package:mornye/services/online_stream_cache.dart';

const List<int> onlineStreamCachePresetsMb = [512, 1024, 2048, 4096];

class OnlineStreamSettings {
  const OnlineStreamSettings({
    this.enabled = true,
    this.maxCacheMb = 1024,
    this.qualityByProvider = const {},
  });

  final bool enabled;
  final int maxCacheMb;

  /// Per-extension exact quality option IDs (keyed by lowercased extension ID).
  /// Missing or empty entries fall back to the global download quality setting.
  final Map<String, String> qualityByProvider;

  int get maxCacheBytes => maxCacheMb * 1024 * 1024;

  String? qualityForProvider(String providerId) {
    final key = providerId.trim().toLowerCase();
    if (key.isEmpty) return null;
    final value = qualityByProvider[key]?.trim();
    return (value == null || value.isEmpty) ? null : value;
  }

  OnlineStreamSettings copyWith({
    bool? enabled,
    int? maxCacheMb,
    Map<String, String>? qualityByProvider,
  }) => OnlineStreamSettings(
    enabled: enabled ?? this.enabled,
    maxCacheMb: maxCacheMb ?? this.maxCacheMb,
    qualityByProvider: qualityByProvider ?? this.qualityByProvider,
  );
}

class OnlineStreamSettingsNotifier extends Notifier<OnlineStreamSettings> {
  static const _enabledKey = 'online_stream_enabled';
  static const _maxCacheMbKey = 'online_stream_max_cache_mb';
  static const _qualityByProviderKey = 'online_stream_quality_by_provider';

  @override
  OnlineStreamSettings build() {
    unawaited(_load());
    return const OnlineStreamSettings();
  }

  static Map<String, String> _parseQualityMap(String? raw) {
    if (raw == null || raw.isEmpty) return const {};
    try {
      final decoded = jsonDecode(raw);
      if (decoded is! Map) return const {};
      final result = <String, String>{};
      for (final entry in decoded.entries) {
        final key = entry.key.toString().trim().toLowerCase();
        final value = entry.value?.toString().trim() ?? '';
        if (key.isNotEmpty && value.isNotEmpty) {
          result[key] = value;
        }
      }
      return Map.unmodifiable(result);
    } catch (_) {
      return const {};
    }
  }

  Future<void> _load() async {
    try {
      final prefs = await SharedPreferences.getInstance();
      final enabled = prefs.getBool(_enabledKey) ?? true;
      final rawMb = prefs.getInt(_maxCacheMbKey) ?? 1024;
      final maxMb = onlineStreamCachePresetsMb.contains(rawMb) ? rawMb : 1024;
      final qualityByProvider = _parseQualityMap(
        prefs.getString(_qualityByProviderKey),
      );
      if (!ref.mounted) return;
      state = OnlineStreamSettings(
        enabled: enabled,
        maxCacheMb: maxMb,
        qualityByProvider: qualityByProvider,
      );
      OnlineStreamCache.instance.setMaxBytes(state.maxCacheBytes);
    } catch (_) {}
  }

  Future<void> setEnabled(bool value) async {
    state = state.copyWith(enabled: value);
    try {
      final prefs = await SharedPreferences.getInstance();
      await prefs.setBool(_enabledKey, value);
    } catch (_) {}
  }

  Future<void> setMaxCacheMb(int mb) async {
    final normalized = onlineStreamCachePresetsMb.contains(mb) ? mb : 1024;
    state = state.copyWith(maxCacheMb: normalized);
    OnlineStreamCache.instance.setMaxBytes(state.maxCacheBytes);
    try {
      final prefs = await SharedPreferences.getInstance();
      await prefs.setInt(_maxCacheMbKey, normalized);
    } catch (_) {}
  }

  /// Stores the exact [qualityId] for [providerId], or clears it when null/empty
  /// to fall back to global download settings. Applies to subsequent tracks.
  Future<void> setQualityForProvider(
    String providerId,
    String? qualityId,
  ) async {
    final key = providerId.trim().toLowerCase();
    if (key.isEmpty) return;
    final next = Map<String, String>.from(state.qualityByProvider);
    final normalized = qualityId?.trim() ?? '';
    if (normalized.isEmpty) {
      next.remove(key);
    } else {
      next[key] = normalized;
    }
    state = state.copyWith(qualityByProvider: Map.unmodifiable(next));
    // Stop pending prefetches queued for the previous quality without
    // interrupting the currently playing track.
    OnlineStreamCache.instance.cancelPrefetch();
    try {
      final prefs = await SharedPreferences.getInstance();
      await prefs.setString(_qualityByProviderKey, jsonEncode(next));
    } catch (_) {}
  }
}

final onlineStreamSettingsProvider =
    NotifierProvider<OnlineStreamSettingsNotifier, OnlineStreamSettings>(
      OnlineStreamSettingsNotifier.new,
    );
