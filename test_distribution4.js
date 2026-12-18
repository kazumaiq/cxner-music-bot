'use strict';

const assert = require('node:assert/strict');
const { validateCover, validateWav, validateVideoShot } = require('./lib/fileValidator');
const { createDistribution4, normalizeRelease4 } = require('./lib/distribution4');

function makeJpgBuffer(width, height) {
  // Minimal SOI + SOF0(FFC0) marker
  const buf = Buffer.alloc(24);
  buf[0] = 0xff; buf[1] = 0xd8; // SOI
  buf[2] = 0xff; buf[3] = 0xc0; // SOF0
  buf.writeUInt16BE(17, 4);     // segment length
  buf[6] = 8;                   // precision
  buf.writeUInt16BE(height, 7);
  buf.writeUInt16BE(width, 9);
  buf[11] = 3;
  return buf;
}

function makeWavBuffer(sr, bps, ch) {
  const buf = Buffer.alloc(44);
  buf.write('RIFF', 0, 'ascii');
  buf.writeUInt32LE(36, 4);
  buf.write('WAVE', 8, 'ascii');
  buf.write('fmt ', 12, 'ascii');
  buf.writeUInt32LE(16, 16);
  buf.writeUInt16LE(1, 20); // PCM
  buf.writeUInt16LE(ch, 22);
  buf.writeUInt32LE(sr, 24);
  buf.writeUInt32LE(sr * ch * (bps / 8), 28);
  buf.writeUInt16LE(ch * (bps / 8), 32);
  buf.writeUInt16LE(bps, 34);
  buf.write('data', 36, 'ascii');
  buf.writeUInt32LE(0, 40);
  return buf;
}

function box(type, payload) {
  const b = Buffer.alloc(8 + payload.length);
  b.writeUInt32BE(8 + payload.length, 0);
  b.write(type, 4, 'ascii');
  payload.copy(b, 8);
  return b;
}

function makeMp4VideoShot({ width = 404, height = 720, durationSec = 10, hasAudio = false, h264 = true } = {}) {
  const ftyp = box('ftyp', Buffer.from('isom\0\0\x02\0isomiso2avc1', 'ascii'));
  const mvhdPayload = Buffer.alloc(24);
  mvhdPayload.writeUInt32BE(1000, 12); // timescale
  mvhdPayload.writeUInt32BE(durationSec * 1000, 16); // duration
  const mvhd = box('mvhd', mvhdPayload);

  const tkhdPayload = Buffer.alloc(84);
  tkhdPayload.writeUInt32BE(width << 16, 76);
  tkhdPayload.writeUInt32BE(height << 16, 80);
  const tkhd = box('tkhd', tkhdPayload);

  const hdlrVidePayload = Buffer.alloc(12);
  hdlrVidePayload.write('vide', 8, 'ascii');
  const hdlrVide = box('hdlr', hdlrVidePayload);

  const codec = h264 ? 'avc1' : 'hev1';
  const codecBox = box(codec, Buffer.alloc(8));
  const stsd = box('stsd', Buffer.concat([Buffer.from([0, 0, 0, 0, 0, 0, 0, 1]), codecBox]));
  const trakVideo = box('trak', Buffer.concat([tkhd, hdlrVide, stsd]));

  const moovChildren = [mvhd, trakVideo];
  if (hasAudio) {
    const hdlrSounPayload = Buffer.alloc(12);
    hdlrSounPayload.write('soun', 8, 'ascii');
    moovChildren.push(box('trak', box('hdlr', hdlrSounPayload)));
  }
  const moov = box('moov', Buffer.concat(moovChildren));
  return Buffer.concat([ftyp, moov]);
}

async function run() {
  // 1. Cover validation
  assert.equal(validateCover(makeJpgBuffer(3000, 3000), 'cover.jpg', 1024 * 1024).ok, true, '3000x3000 JPG should pass');
  assert.equal(validateCover(makeJpgBuffer(1000, 1000), 'cover.jpg', 1024 * 1024).ok, false, '1000x1000 JPG should fail');
  assert.equal(validateCover(makeJpgBuffer(3000, 3000), 'cover.jpg', 25 * 1024 * 1024).ok, false, '>20MB JPG should fail');

  // 2. WAV validation (incl. empty PAD/JUNK chunk before fmt & RF64)
  assert.equal(validateWav(makeWavBuffer(44100, 16, 2), 't.wav', 1024).ok, true, '44100/16/stereo WAV should pass');
  const wavWithZeroChunk = Buffer.concat([
    Buffer.from('RIFF\x34\x00\x00\x00WAVEJUNK\x00\x00\x00\x00', 'latin1'),
    makeWavBuffer(44100, 16, 2).subarray(12),
  ]);
  assert.equal(validateWav(wavWithZeroChunk, 'junk.wav', 1024).ok, true, 'WAV with 0-byte JUNK chunk before fmt should pass');
  assert.equal(validateWav(makeWavBuffer(48000, 16, 2), 't.wav', 1024).ok, false, '48000Hz WAV should fail');
  assert.equal(validateWav(makeWavBuffer(44100, 24, 2), 't.wav', 1024).ok, false, '24-bit WAV should fail');
  assert.equal(validateWav(makeWavBuffer(44100, 16, 1), 't.wav', 1024).ok, false, 'Mono WAV should fail');

  // 3. Video-shot validation
  assert.equal(validateVideoShot(makeMp4VideoShot(), 'v.mp4', 1024).ok, true, '404x720 10s silent H264 MP4 should pass');
  assert.equal(validateVideoShot(makeMp4VideoShot({ hasAudio: true }), 'v.mp4', 1024).ok, false, 'MP4 with audio should fail');
  assert.equal(validateVideoShot(makeMp4VideoShot({ durationSec: 25 }), 'v.mp4', 1024).ok, false, 'MP4 >20s should fail');

  // 4. Distribution4 card + partial failure & retry without duplicates
  const sentDocs = [];
  let failOnce = true;
  const mockDb = { '12345': [] };
  const d4 = createDistribution4({
    tg: async (method, payload) => {
      if (method === 'sendDocument') {
        if (failOnce && payload.document === 'wav_id_1') {
          failOnce = false;
          throw new Error('Temporary TG error');
        }
        sentDocs.push(payload);
        return { message_id: 900 + sentDocs.length };
      }
      return { message_id: 500 };
    },
    db: mockDb,
    saveDB: () => {},
    ce: (_, f) => f,
    ebtn: (t, _, e) => ({ text: t, ...e }),
    STATUS: { ON_UPLOAD: 'on_upload', PENDING: 'pending', APPROVED: 'approved', NEED_FIX: 'need_fix', REJECTED: 'rejected' },
    STATUS_TEXT: {},
    STATUS_EMOJI_HTML: {},
    MOD_CHAT: -1001,
    moderationPayload: (o) => ({ chat_id: -1001, ...o }),
  });

  const epRel = normalizeRelease4({
    type: 'EP',
    name: 'Cyber Pulse',
    subname: 'Original',
    date: '23.02.2027',
    genre: 'Phonk',
    meta_lang: 'Русский',
    tracks: [
      { title: 'Cyber Pulse', version: 'Original', explicit: false },
      { title: 'Neon Rain', version: 'Slowed', explicit: true },
    ],
    artists: [{ stage_name: 'kazumaiq', full_name: 'Иван Иванов', yandex_url: 'https://music.yandex.ru/artist/1' }],
    contributors: [{ full_name: 'Пётр Петров', roles: ['composer', 'producer'] }],
    ai_usage: { beatmaking: true },
    files_manifest: [
      { id: 'cover', file_type: 'cover', original_filename: 'cover.jpg', telegram_file_id: 'cover_id_1' },
      { id: 'wav_0', file_type: 'wav', track_index: 0, original_filename: 't1.wav', telegram_file_id: 'wav_id_1' },
      { id: 'wav_1', file_type: 'wav', track_index: 1, original_filename: 't2.wav', telegram_file_id: 'wav_id_2' },
    ],
  }, mockDb, '12345', { username: 'kazumaiq' });

  const card = d4.formatV4ModerationCard(epRel, { username: 'kazumaiq' }, '12345');
  assert.ok(card.includes('НОВАЯ ЗАЯВКА НА РЕЛИЗ'), 'Card header');
  assert.ok(card.includes('#CM-0001'), 'Release code');
  assert.ok(card.includes('1. <b>Cyber Pulse</b>'), 'Track 1');
  assert.ok(card.includes('2. <b>Neon Rain</b>'), 'Track 2');
  assert.ok(card.includes('Создание бита: Да'), 'AI usage');

  epRel.moderation_card_message_id = 777;
  const firstPass = await d4.deliverV4FilesToModeration(epRel);
  assert.equal(firstPass.delivered, 2);
  assert.equal(firstPass.failed, 1);
  assert.ok(sentDocs.every((d) => d.reply_to_message_id === 777), 'All documents must reply to card');

  const retryPass = await d4.deliverV4FilesToModeration(epRel, { onlyUndelivered: true });
  assert.equal(retryPass.delivered, 1, 'Only the 1 failed WAV should be retried');
  assert.equal(retryPass.skipped, 2, '2 already delivered files must not duplicate');
  assert.equal(retryPass.failed, 0);

  console.log('ALL CXRNER MUSIC 4.0 TESTS PASSED');
}

run().catch((e) => {
  console.error(e);
  process.exit(1);
});
