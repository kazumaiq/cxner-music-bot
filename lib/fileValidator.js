'use strict';

// Real binary header inspectors for CXRNER MUSIC 4.0 (zero external native deps).
// Never mutates or re-encodes original files.

function readU16BE(buf, off) {
  return ((buf[off] << 8) | buf[off + 1]) >>> 0;
}
function readU32BE(buf, off) {
  return (
    ((buf[off] * 0x1000000) + ((buf[off + 1] << 16) | (buf[off + 2] << 8) | buf[off + 3])) >>> 0
  );
}
function readU16LE(buf, off) {
  return (buf[off] | (buf[off + 1] << 8)) >>> 0;
}
function readU32LE(buf, off) {
  return (
    (buf[off] | (buf[off + 1] << 8) | (buf[off + 2] << 16) | (buf[off + 3] * 0x1000000)) >>> 0
  );
}
function ascii(buf, start, len) {
  return buf.subarray(start, start + len).toString('ascii');
}

/**
 * Inspect JPEG dimensions from raw Buffer without re-encoding.
 * Verifies SOI (FF D8) and scans SOF0..SOF3/SOF5..SOF7/SOF9..SOF11/SOF13..SOF15 markers.
 */
function inspectJpegBuffer(buf) {
  if (!Buffer.isBuffer(buf) || buf.length < 4) {
    return { valid: false, reason: 'Файл пуст или повреждён.' };
  }
  const isJpg = buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff;
  if (!isJpg) {
    const isPng = buf[0] === 0x89 && buf[1] === 0x50 && buf[2] === 0x4e && buf[3] === 0x47;
    if (isPng) {
      return { valid: false, format: 'PNG', reason: 'Обнаружен формат PNG вместо JPG. Нужен оригинальный JPG.' };
    }
    return { valid: false, format: 'UNKNOWN', reason: 'Файл не является корректным изображением JPG.' };
  }

  let offset = 2;
  while (offset + 4 < buf.length) {
    if (buf[offset] !== 0xff) {
      offset += 1;
      continue;
    }
    while (offset < buf.length && buf[offset] === 0xff) offset += 1;
    if (offset >= buf.length) break;
    const marker = buf[offset];
    offset += 1;
    if (marker === 0xd8 || marker === 0xd9 || (marker >= 0xd0 && marker <= 0xd7) || marker === 0x01) {
      continue;
    }
    if (offset + 2 > buf.length) break;
    const segLen = readU16BE(buf, offset);
    if (segLen < 2 || offset + segLen > buf.length) break;

    const isSof =
      (marker >= 0xc0 && marker <= 0xc3) ||
      (marker >= 0xc5 && marker <= 0xc7) ||
      (marker >= 0xc9 && marker <= 0xcb) ||
      (marker >= 0xcd && marker <= 0xcf);
    if (isSof && segLen >= 7) {
      const height = readU16BE(buf, offset + 3);
      const width = readU16BE(buf, offset + 5);
      return { valid: true, format: 'JPG', width, height };
    }
    offset += segLen;
  }

  return { valid: false, format: 'JPG', reason: 'Не удалось прочитать разрешение JPG (повреждён заголовок).' };
}

function inspectImageProofBuffer(buf) {
  if (!Buffer.isBuffer(buf) || buf.length < 24) {
    return { valid: false, reason: 'Файл пуст или слишком мал.' };
  }
  if (buf[0] === 0x89 && buf[1] === 0x50 && buf[2] === 0x4e && buf[3] === 0x47) {
    const width = readU32BE(buf, 16);
    const height = readU32BE(buf, 20);
    return { valid: true, format: 'PNG', width, height };
  }
  const jpg = inspectJpegBuffer(buf);
  if (jpg.valid) return jpg;
  return { valid: false, reason: 'Доказательство должно быть в формате PNG или JPG.' };
}

/**
 * Inspect WAV RIFF header: checks RIFF/WAVE, fmt chunk -> PCM (1 or 65534), 44100 Hz, 16-bit, Stereo (2 ch).
 */
function inspectWavBuffer(buf) {
  if (!Buffer.isBuffer(buf) || buf.length < 44) {
    return { valid: false, reason: 'Файл не является корректным WAV (слишком короткий заголовок).' };
  }
  const head4 = ascii(buf, 0, 4);
  if ((head4 !== 'RIFF' && head4 !== 'RF64') || ascii(buf, 8, 4) !== 'WAVE') {
    return { valid: false, reason: 'Неверная сигнатура WAV (ожидается RIFF/WAVE). Проверьте, что это не переименованный MP3/FLAC.' };
  }

  let offset = 12;
  while (offset + 8 <= buf.length) {
    const chunkId = ascii(buf, offset, 4);
    const chunkSize = readU32LE(buf, offset + 4);
    if (chunkId === 'fmt ') {
      if (offset + 8 + 16 > buf.length) {
        return { valid: false, reason: 'Повреждён блок fmt в WAV.' };
      }
      const audioFormat = readU16LE(buf, offset + 8);
      const channels = readU16LE(buf, offset + 10);
      const sampleRate = readU32LE(buf, offset + 12);
      const bitsPerSample = readU16LE(buf, offset + 22);
      return {
        valid: true,
        format: 'WAV',
        audioFormat,
        channels,
        sampleRate,
        bitsPerSample
      };
    }
    const advance = 8 + chunkSize + (chunkSize % 2);
    if (advance < 8) break;
    offset += advance;
  }

  return { valid: false, reason: 'В WAV-файле не найден блок fmt с параметрами аудио.' };
}

/**
 * Inspect MP4 boxes (ftyp, moov -> mvhd, trak -> hdlr/tkhd/stsd) for Video-Shot:
 * MP4, H.264 (avc1), 404x720, 5..20 sec, NO audio track (soun).
 */
function inspectMp4Buffer(buf) {
  if (!Buffer.isBuffer(buf) || buf.length < 24) {
    return { valid: false, reason: 'Файл не является корректным MP4.' };
  }
  if (ascii(buf, 4, 4) !== 'ftyp') {
    return { valid: false, reason: 'Неверная сигнатура MP4 (отсутствует ftyp).' };
  }

  let durationSec = null;
  let width = null;
  let height = null;
  let hasVideo = false;
  let hasAudio = false;
  let hasH264 = false;

  function scanBoxes(start, end) {
    let off = start;
    while (off + 8 <= end) {
      let size = readU32BE(buf, off);
      const type = ascii(buf, off + 4, 4);
      let header = 8;
      if (size === 1 && off + 16 <= end) {
        size = Number(buf.readBigUInt64BE(off + 8));
        header = 16;
      } else if (size === 0) {
        size = end - off;
      }
      if (!Number.isFinite(size) || size < header || off + size > end) break;
      const boxStart = off + header;
      const boxEnd = off + size;

      if (type === 'mvhd' && boxStart + 20 <= boxEnd) {
        const version = buf[boxStart];
        if (version === 0 && boxStart + 20 <= boxEnd) {
          const timescale = readU32BE(buf, boxStart + 12);
          const dur = readU32BE(buf, boxStart + 16);
          if (timescale > 0) durationSec = dur / timescale;
        } else if (version === 1 && boxStart + 32 <= boxEnd) {
          const timescale = readU32BE(buf, boxStart + 20);
          const dur = Number(buf.readBigUInt64BE(boxStart + 24));
          if (timescale > 0) durationSec = dur / timescale;
        }
      } else if (type === 'tkhd' && boxStart + 84 <= boxEnd) {
        const version = buf[boxStart];
        const wOff = version === 1 ? boxStart + 88 : boxStart + 76;
        const hOff = wOff + 4;
        if (hOff + 4 <= boxEnd) {
          const w = readU32BE(buf, wOff) >> 16;
          const h = readU32BE(buf, hOff) >> 16;
          if (w > 0 && h > 0) {
            width = w;
            height = h;
          }
        }
      } else if (type === 'hdlr' && boxStart + 12 <= boxEnd) {
        const subType = ascii(buf, boxStart + 8, 4);
        if (subType === 'vide') hasVideo = true;
        if (subType === 'soun') hasAudio = true;
      } else if (type === 'avc1' || type === 'avc3') {
        hasH264 = true;
      } else if (['moov', 'trak', 'mdia', 'minf', 'stbl', 'stsd'].includes(type)) {
        const childStart = type === 'stsd' ? boxStart + 8 : boxStart;
        if (childStart < boxEnd) scanBoxes(childStart, boxEnd);
      }

      off = boxEnd;
    }
  }

  scanBoxes(0, buf.length);

  return {
    valid: true,
    format: 'MP4',
    hasVideo,
    hasAudio,
    hasH264,
    width,
    height,
    durationSec
  };
}

function validateCover(buf, fileName, fileSizeBytes) {
  const maxBytes = 20 * 1024 * 1024;
  if (fileSizeBytes > maxBytes) {
    return {
      ok: false,
      error: `Размер обложки (${(fileSizeBytes / (1024 * 1024)).toFixed(1)} МБ) превышает лимит 20 МБ.`
    };
  }
  const meta = inspectJpegBuffer(buf);
  if (!meta.valid) {
    return { ok: false, error: meta.reason };
  }
  if (meta.width !== 3000 || meta.height !== 3000) {
    return {
      ok: false,
      meta,
      error: `Разрешение обложки ${meta.width}×${meta.height} px. Требуется ровно 3000×3000 px.`
    };
  }
  return { ok: true, meta };
}

function validateWav(buf, fileName, fileSizeBytes) {
  const meta = inspectWavBuffer(buf);
  if (!meta.valid) {
    return { ok: false, error: meta.reason };
  }
  const issues = [];
  if (meta.audioFormat !== 1 && meta.audioFormat !== 65534) {
    issues.push(`формат PCM (код ${meta.audioFormat}, нужен uncompressed PCM)`);
  }
  if (meta.sampleRate !== 44100) {
    issues.push(`частота ${meta.sampleRate} Hz (нужно 44100 Hz)`);
  }
  if (meta.bitsPerSample !== 16) {
    issues.push(`разрядность ${meta.bitsPerSample} bit (нужно 16 bit)`);
  }
  if (meta.channels !== 2) {
    issues.push(`каналы: ${meta.channels} (нужно Stereo / 2 канала)`);
  }
  if (issues.length) {
    return {
      ok: false,
      meta,
      error: `WAV-файл не соответствует требованиям: ${issues.join(', ')}.`
    };
  }
  return { ok: true, meta: { ...meta, fileSizeBytes } };
}

function validateVideoShot(buf, fileName, fileSizeBytes) {
  const meta = inspectMp4Buffer(buf);
  if (!meta.valid) {
    return { ok: false, error: meta.reason };
  }
  const issues = [];
  if (!meta.hasVideo) issues.push('не найдена видеодорожка');
  if (meta.hasAudio) issues.push('обнаружена аудиодорожка (видео-шот должен быть без звука)');
  if (meta.width && meta.height && (meta.width !== 404 || meta.height !== 720)) {
    issues.push(`разрешение ${meta.width}×${meta.height} (нужно 404×720 px, 9:16)`);
  }
  if (meta.durationSec !== null && (meta.durationSec < 4.5 || meta.durationSec > 20.5)) {
    issues.push(`длительность ${meta.durationSec.toFixed(1)} сек (нужно 5–20 сек)`);
  }
  if (meta.hasVideo && !meta.hasH264) {
    issues.push('кодек не H.264 (требуется MP4 H.264)');
  }
  if (issues.length) {
    return {
      ok: false,
      meta,
      error: `Видео-шот не соответствует требованиям: ${issues.join(', ')}.`
    };
  }
  return { ok: true, meta: { ...meta, fileSizeBytes } };
}

module.exports = {
  inspectJpegBuffer,
  inspectImageProofBuffer,
  inspectWavBuffer,
  inspectMp4Buffer,
  validateCover,
  validateWav,
  validateVideoShot
};
