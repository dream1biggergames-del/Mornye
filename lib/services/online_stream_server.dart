import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:mornye/utils/logger.dart';

final _log = AppLogger('OnlineStreamServer');

/// Represents a single progressive loopback streaming session backed by a
/// sequentially growing `.partial` file that promotes to [finalPath].
class OnlineStreamSession {
  OnlineStreamSession._({
    required this.token,
    required this.url,
    required this.partialPath,
    required this.contentType,
    required void Function(String token) onDispose,
  }) : _onDispose = onDispose;

  final String token;
  final String url;
  final String partialPath;
  final String contentType;
  final void Function(String token) _onDispose;

  String? _finalPath;
  bool _finished = false;
  bool _failed = false;
  DateTime? _finishedAt;

  String? get finalPath => _finalPath;
  bool get finished => _finished;
  bool get failed => _failed;
  DateTime? get finishedAt => _finishedAt;

  void markFinished(String finalPath) {
    _finalPath = finalPath;
    _finished = true;
    _failed = false;
    _finishedAt = DateTime.now();
  }

  void markFailed() {
    _failed = true;
    _finished = true;
    _finishedAt = DateTime.now();
  }

  void dispose() => _onDispose(token);
}

/// Zero-lock loopback HTTP server that serves sequentially downloaded audio
/// files to `libmpv` while they are still arriving on disk.
///
/// On Windows, holding a `RandomAccessFile` open across async gaps blocks
/// Rust's `rename(.partial -> target)` with a sharing violation. Every read
/// iteration therefore opens, seeks, reads one chunk, and immediately closes
/// the handle before flushing or sleeping.
class OnlineStreamServer {
  OnlineStreamServer();

  static final OnlineStreamServer instance = OnlineStreamServer();

  static const int _readChunkBytes = 64 * 1024;
  static const int _maxCompletedSessions = 32;
  static const Duration _completedSessionTtl = Duration(minutes: 10);
  static const Duration _pollInterval = Duration(milliseconds: 40);

  HttpServer? _server;
  Future<HttpServer>? _binding;
  int _tokenCounter = 0;
  final Map<String, OnlineStreamSession> _sessions = {};

  /// Returns an audio MIME type when [head] starts with a sequentially
  /// streamable container/frame header (FLAC, MP3, Ogg). Returns `null` for
  /// MP4/M4A (`ftyp`), encrypted blobs, or unknown data.
  static String? detectProgressivelyStreamableContentType(Uint8List head) {
    if (head.length < 16) return null;
    // 'fLaC'
    if (head[0] == 0x66 &&
        head[1] == 0x4C &&
        head[2] == 0x61 &&
        head[3] == 0x43) {
      return 'audio/flac';
    }
    // 'ID3'
    if (head[0] == 0x49 && head[1] == 0x44 && head[2] == 0x33) {
      return 'audio/mpeg';
    }
    // MPEG audio frame sync (11 set bits)
    if (head[0] == 0xFF && (head[1] & 0xE0) == 0xE0) {
      return 'audio/mpeg';
    }
    // 'OggS'
    if (head[0] == 0x4F &&
        head[1] == 0x67 &&
        head[2] == 0x67 &&
        head[3] == 0x53) {
      return 'audio/ogg';
    }
    return null;
  }

  Future<HttpServer> _ensureServer() {
    final existing = _server;
    if (existing != null) return Future.value(existing);
    return _binding ??= _bind();
  }

  Future<HttpServer> _bind() async {
    final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    _server = server;
    server.listen(
      _handleRequest,
      onError: (Object error) =>
          _log.w('OnlineStreamServer socket error: $error'),
    );
    return server;
  }

  Future<OnlineStreamSession> startSession({
    required String partialPath,
    required String contentType,
  }) async {
    final server = await _ensureServer();
    _pruneSessions();
    final token = '${DateTime.now().microsecondsSinceEpoch}_${++_tokenCounter}';
    final url = 'http://127.0.0.1:${server.port}/stream/$token';
    final session = OnlineStreamSession._(
      token: token,
      url: url,
      partialPath: partialPath,
      contentType: contentType,
      onDispose: _sessions.remove,
    );
    _sessions[token] = session;
    return session;
  }

  void _pruneSessions() {
    final now = DateTime.now();
    _sessions.removeWhere((_, session) {
      final finishedAt = session.finishedAt;
      return finishedAt != null &&
          now.difference(finishedAt) > _completedSessionTtl;
    });
    if (_sessions.length <= _maxCompletedSessions) return;
    final completedKeys = _sessions.entries
        .where((e) => e.value.finished)
        .map((e) => e.key)
        .toList(growable: false);
    for (final key in completedKeys) {
      if (_sessions.length <= _maxCompletedSessions) break;
      _sessions.remove(key);
    }
  }

  Future<void> _handleRequest(HttpRequest request) async {
    final response = request.response;
    try {
      final segments = request.uri.pathSegments;
      if (request.method != 'GET' && request.method != 'HEAD' ||
          segments.length != 2 ||
          segments[0] != 'stream') {
        response.statusCode = HttpStatus.notFound;
        await response.close();
        return;
      }

      final session = _sessions[segments[1]];
      if (session == null) {
        response.statusCode = HttpStatus.notFound;
        await response.close();
        return;
      }

      if (session.finished) {
        await _serveCompleted(request, session);
      } else {
        await _serveProgressive(request, session);
      }
    } catch (_) {
      try {
        await response.close();
      } catch (_) {}
    }
  }

  Future<void> _serveCompleted(
    HttpRequest request,
    OnlineStreamSession session,
  ) async {
    final response = request.response;
    final finalPath = session.finalPath;
    if (session.failed || finalPath == null) {
      response.statusCode = HttpStatus.notFound;
      await response.close();
      return;
    }

    final file = File(finalPath);
    if (!await file.exists()) {
      response.statusCode = HttpStatus.notFound;
      await response.close();
      return;
    }

    final totalLength = await file.length();
    response.headers.set(HttpHeaders.contentTypeHeader, session.contentType);
    response.headers.set(HttpHeaders.acceptRangesHeader, 'bytes');

    var start = 0;
    var end = totalLength - 1;
    final rangeHeader = request.headers.value(HttpHeaders.rangeHeader);
    if (rangeHeader != null && totalLength > 0) {
      final match = RegExp(r'^bytes=(\d*)-(\d*)$').firstMatch(rangeHeader.trim());
      if (match != null) {
        final rawStart = match.group(1) ?? '';
        final rawEnd = match.group(2) ?? '';
        if (rawStart.isEmpty && rawEnd.isNotEmpty) {
          final suffix = int.tryParse(rawEnd) ?? 0;
          start = (totalLength - suffix).clamp(0, totalLength - 1);
          end = totalLength - 1;
        } else {
          start = int.tryParse(rawStart) ?? 0;
          end = rawEnd.isEmpty ? totalLength - 1 : (int.tryParse(rawEnd) ?? end);
        }
        if (start < 0 || start >= totalLength || end < start) {
          response.statusCode = HttpStatus.requestedRangeNotSatisfiable;
          response.headers.set(
            HttpHeaders.contentRangeHeader,
            'bytes */$totalLength',
          );
          await response.close();
          return;
        }
        if (end >= totalLength) end = totalLength - 1;
        response.statusCode = HttpStatus.partialContent;
        response.headers.set(
          HttpHeaders.contentRangeHeader,
          'bytes $start-$end/$totalLength',
        );
      }
    }

    final length = totalLength == 0 ? 0 : (end - start + 1);
    response.contentLength = length;
    if (request.method == 'HEAD' || length == 0) {
      await response.close();
      return;
    }

    var offset = start;
    var remaining = length;
    while (remaining > 0) {
      final toRead =
          remaining < _readChunkBytes ? remaining : _readChunkBytes;
      final bytes = await _readChunkClosed(finalPath, offset, toRead);
      if (bytes == null || bytes.isEmpty) break;
      response.add(bytes);
      await response.flush();
      offset += bytes.length;
      remaining -= bytes.length;
    }
    await response.close();
  }

  Future<void> _serveProgressive(
    HttpRequest request,
    OnlineStreamSession session,
  ) async {
    final response = request.response;
    response.statusCode = HttpStatus.ok;
    response.headers.set(HttpHeaders.contentTypeHeader, session.contentType);
    response.headers.set(HttpHeaders.acceptRangesHeader, 'none');
    response.contentLength = -1;
    if (request.method == 'HEAD') {
      await response.close();
      return;
    }

    var offset = 0;
    while (true) {
      final finalPath = session.finalPath;
      String activePath;
      if (finalPath != null && await _existsSafe(finalPath)) {
        activePath = finalPath;
      } else {
        activePath = session.partialPath;
      }

      Uint8List? bytes;
      try {
        bytes = await _readChunkClosed(activePath, offset, _readChunkBytes);
      } on FileSystemException {
        // The partial file may have just been renamed to finalPath.
        if (session.finalPath != null) {
          bytes = await _readChunkClosed(
            session.finalPath!,
            offset,
            _readChunkBytes,
          );
        }
      }

      if (bytes != null && bytes.isNotEmpty) {
        response.add(bytes);
        await response.flush();
        offset += bytes.length;
        continue;
      }

      if (session.finished) {
        // Final drain check after promotion to finalPath.
        if (session.finalPath != null && activePath != session.finalPath) {
          final tail = await _readChunkClosed(
            session.finalPath!,
            offset,
            _readChunkBytes,
          );
          if (tail != null && tail.isNotEmpty) {
            response.add(tail);
            await response.flush();
            offset += tail.length;
            continue;
          }
        }
        break;
      }

      if (session.failed) break;
      await Future<void>.delayed(_pollInterval);
    }

    await response.close();
  }

  static Future<bool> _existsSafe(String path) async {
    try {
      return await File(path).exists();
    } catch (_) {
      return false;
    }
  }

  /// Opens [path], reads up to [maxBytes] from [offset], and closes the handle
  /// immediately so Windows never blocks file rename operations.
  static Future<Uint8List?> _readChunkClosed(
    String path,
    int offset,
    int maxBytes,
  ) async {
    RandomAccessFile? raf;
    try {
      final file = File(path);
      if (!await file.exists()) return null;
      raf = await file.open(mode: FileMode.read);
      final length = await raf.length();
      if (offset >= length) return Uint8List(0);
      await raf.setPosition(offset);
      final toRead = (length - offset) < maxBytes ? (length - offset) : maxBytes;
      return await raf.read(toRead);
    } on PathNotFoundException {
      return null;
    } finally {
      if (raf != null) {
        try {
          await raf.close();
        } catch (_) {}
      }
    }
  }

  Future<void> close() async {
    final server = _server;
    _server = null;
    _binding = null;
    _sessions.clear();
    if (server != null) {
      await server.close(force: true);
    }
  }
}
