'use strict';

const {
  validateCover,
  validateWav,
  inspectImageProofBuffer,
  validateVideoShot,
} = require('./fileValidator');

const MAX_TG_GETFILE_BYTES = 20 * 1024 * 1024;
const MAX_TG_DOCUMENT_BYTES = 50 * 1024 * 1024;

function escHtml(v) {
  return String(v == null ? '' : v)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

function cleanStr(v, max = 500) {
  const s = String(v == null ? '' : v).trim();
  return s.length > max ? s.slice(0, max) : s;
}

function isValidHttpUrl(v) {
  try {
    const u = new URL(String(v || '').trim());
    return u.protocol === 'http:' || u.protocol === 'https:';
  } catch {
    return false;
  }
}

function isCloudUrl(v) {
  if (!isValidHttpUrl(v)) return false;
  return true;
}

function formatBytes(bytes) {
  const b = Number(bytes || 0);
  if (!b) return '0 Б';
  if (b < 1024) return `${b} Б`;
  if (b < 1024 * 1024) return `${(b / 1024).toFixed(1)} КБ`;
  return `${(b / (1024 * 1024)).toFixed(2)} МБ`;
}

function generateReleaseCode(db) {
  let maxNum = 0;
  let total = 0;
  if (db && typeof db === 'object') {
    for (const k of Object.keys(db)) {
      if (k.startsWith('_') || !Array.isArray(db[k])) continue;
      for (const f of db[k]) {
        total += 1;
        const m = String((f && f.release_code) || '').match(/CM-(\d+)/i);
        if (m) maxNum = Math.max(maxNum, Number(m[1]));
      }
    }
  }
  const next = Math.max(maxNum + 1, total + 1);
  return `#CM-${String(next).padStart(4, '0')}`;
}

function createEmptyV4Draft(db, uid, user) {
  const uname = user && user.username ? `@${user.username}` : cleanStr(user && user.first_name, 60);
  const year = new Date().getFullYear();
  return {
    release_version: '4.0',
    release_code: generateReleaseCode(db),
    transfer_method: 'telegram',
    cloud_url: '',
    type: 'Single',
    name: '',
    subname: '',
    meta_lang: 'Русский',
    date: '',
    genre: '',
    publisher: 'CXRNER MUSIC',
    copyright_c: `© ${year} ${uname || 'Artist'}`,
    copyright_p: `℗ ${year} ${uname || 'Artist'}`,
    upc: '',
    catalog_number: '',
    cover_file_id: '',
    cover_file_name: '',
    cover_file_size: 0,
    cover_url: '',
    tracks: [],
    artists: [],
    contributors: [],
    ai_usage: {
      processing: false,
      vocals: false,
      beatmaking: false,
      full_generation: false,
    },
    materials: {
      lyrics_text: '',
      lyrics_file_id: '',
      ttml_file_id: '',
      karaoke_file_id: '',
      videoshot_file_id: '',
      snippet_file_id: '',
      proof_file_ids: [],
    },
    rights: {
      audio_rights: false,
      cover_rights: false,
      authorship_confirmed: false,
      offer_accepted: false,
      is_verified_account: false,
    },
    files_manifest: [],
    locked: false,
    moderation_history: [],
    tg: user && user.username ? `@${user.username}` : `id:${uid}`,
  };
}

function normalizeRelease4(raw, db, uid, user) {
  const base = createEmptyV4Draft(db, uid, user);
  const src = raw && typeof raw === 'object' ? raw : {};

  const merged = {
    ...base,
    ...src,
    release_version: '4.0',
    release_code: cleanStr(src.release_code, 32) || base.release_code,
    transfer_method: src.transfer_method === 'cloud' ? 'cloud' : 'telegram',
    cloud_url: cleanStr(src.cloud_url || src.link, 1000),
    type: ['Single', 'EP', 'Album'].includes(src.type) ? src.type : (src.type === 'Альбом' ? 'Album' : 'Single'),
    name: cleanStr(src.name || src.title, 200),
    subname: cleanStr(src.subname, 120),
    meta_lang: cleanStr(src.meta_lang || 'Русский', 60),
    date: cleanStr(src.date, 40),
    genre: cleanStr(src.genre, 100),
    publisher: cleanStr(src.publisher || 'CXRNER MUSIC', 120),
    copyright_c: cleanStr(src.copyright_c || base.copyright_c, 160),
    copyright_p: cleanStr(src.copyright_p || base.copyright_p, 160),
    upc: cleanStr(src.upc, 40),
    catalog_number: cleanStr(src.catalog_number, 60),
    ai_usage: {
      ...base.ai_usage,
      ...(src.ai_usage && typeof src.ai_usage === 'object' ? src.ai_usage : {}),
    },
    materials: {
      ...base.materials,
      ...(src.materials && typeof src.materials === 'object' ? src.materials : {}),
    },
    rights: {
      ...base.rights,
      ...(src.rights && typeof src.rights === 'object' ? src.rights : {}),
    },
    tracks: Array.isArray(src.tracks) ? src.tracks : [],
    artists: Array.isArray(src.artists) ? src.artists : [],
    contributors: Array.isArray(src.contributors) ? src.contributors : [],
    files_manifest: Array.isArray(src.files_manifest) ? src.files_manifest : [],
    moderation_history: Array.isArray(src.moderation_history) ? src.moderation_history : [],
  };

  if (!merged.artists.length && src.nick) {
    merged.artists.push({
      stage_name: cleanStr(src.nick, 120),
      full_name: cleanStr(src.full_name || src.fio, 160),
      yandex_url: cleanStr(src.yandex, 500),
      is_primary: true,
    });
  }

  if (!merged.tracks.length && merged.name) {
    merged.tracks.push({
      track_number: 1,
      title: merged.name,
      subname: merged.subname || '',
      version: merged.subname || 'Original',
      genre: merged.genre || '',
      lang: merged.meta_lang || 'Русский',
      explicit: Boolean(src.explicit),
      has_vocals: src.has_vocals !== false,
      is_instrumental: Boolean(src.is_instrumental),
      isrc: cleanStr(src.isrc, 40),
      artists: merged.artists.map((a) => a.stage_name).filter(Boolean),
    });
  }

  // Backward-compatible legacy fields so older lists, search & dashboard keep working
  const primaryArtist = merged.artists[0] || {};
  merged.nick = cleanStr(src.nick || primaryArtist.stage_name || merged.tg, 160);
  merged.yandex = cleanStr(src.yandex || primaryArtist.yandex_url || '', 500);
  merged.link = cleanStr(src.link || merged.cloud_url || merged.cover_url || '', 1000);
  merged.mat = cleanStr(src.mat || (merged.tracks.some((t) => t.explicit) ? 'Да' : 'Нет'), 20);
  merged.tracklist = cleanStr(
    src.tracklist ||
      merged.tracks
        .map((t, i) => `${i + 1}. ${t.title}${t.subname ? ` (${t.subname})` : ''} — ${t.version || 'Original'}`)
        .join('\n'),
    3000
  );
  merged.promo = cleanStr(src.promo || merged.materials.lyrics_text || '', 2000);
  merged.comment = cleanStr(src.comment || '', 2000);

  return merged;
}

function upsertManifestItem(rel, item) {
  if (!Array.isArray(rel.files_manifest)) rel.files_manifest = [];
  const id = cleanStr(item.id, 120) || `${item.file_type}_${item.track_index || 0}_${Date.now()}`;
  const idx = rel.files_manifest.findIndex((x) => x.id === id);
  const next = {
    id,
    file_type: item.file_type || 'other',
    track_index: item.track_index != null ? Number(item.track_index) : null,
    original_filename: cleanStr(item.original_filename, 260),
    mime_type: cleanStr(item.mime_type, 120),
    file_size: Number(item.file_size || 0),
    telegram_file_id: cleanStr(item.telegram_file_id, 260),
    storage_path: cleanStr(item.storage_path, 500),
    local_path: cleanStr(item.local_path, 500),
    public_url: cleanStr(item.public_url, 1000),
    upload_method: item.upload_method || rel.transfer_method || 'telegram',
    validation_status: item.validation_status || 'pending',
    validation_meta: item.validation_meta || {},
    moderation_delivery_status: item.moderation_delivery_status || 'pending',
    moderation_message_id: item.moderation_message_id || null,
    delivery_error: cleanStr(item.delivery_error, 400),
  };
  if (idx >= 0) rel.files_manifest[idx] = { ...rel.files_manifest[idx], ...next };
  else rel.files_manifest.push(next);
  return next;
}

function createDistribution4(deps) {
  const {
    tg,
    db,
    saveDB,
    ce,
    ebtn,
    STATUS,
    STATUS_TEXT,
    STATUS_EMOJI_HTML,
    MOD_CHAT,
    moderationPayload,
    supabaseRequest,
    supabasePatchFormByRelease,
    syncModerationMirror,
    saveModDb,
    submitReleaseToModeration,
    getBotToken,
    getApiBase,
    isSupabaseEnabled,
    isUserVerified,
  } = deps;

  if (!db._directories || typeof db._directories !== 'object') {
    db._directories = {};
  }

  function getDirectory(uid) {
    const key = String(uid);
    if (!db._directories[key]) {
      db._directories[key] = { artists: [], contributors: [] };
    }
    return db._directories[key];
  }

  function saveArtistToDirectory(uid, artist) {
    const dir = getDirectory(uid);
    const stage = cleanStr(artist.stage_name, 120);
    if (!stage) return;
    const idx = dir.artists.findIndex((a) => a.stage_name.toLowerCase() === stage.toLowerCase());
    const entry = {
      stage_name: stage,
      full_name: cleanStr(artist.full_name, 160),
      yandex_url: cleanStr(artist.yandex_url, 500),
    };
    if (idx >= 0) dir.artists[idx] = entry;
    else dir.artists.unshift(entry);
    dir.artists = dir.artists.slice(0, 20);
    saveDB();
  }

  function saveContributorToDirectory(uid, contributor) {
    const dir = getDirectory(uid);
    const fullName = cleanStr(contributor.full_name, 160);
    if (!fullName) return;
    const roles = Array.isArray(contributor.roles) ? contributor.roles : [];
    const idx = dir.contributors.findIndex((c) => c.full_name.toLowerCase() === fullName.toLowerCase());
    const entry = { full_name: fullName, roles };
    if (idx >= 0) {
      const mergedRoles = Array.from(new Set([...(dir.contributors[idx].roles || []), ...roles]));
      dir.contributors[idx] = { full_name: fullName, roles: mergedRoles };
    } else {
      dir.contributors.unshift(entry);
    }
    dir.contributors = dir.contributors.slice(0, 25);
    saveDB();
  }

  async function tgSafe(method, payload, opts) {
    try {
      const res = await tg(method, payload, opts);
      if (res && typeof res === 'object' && 'ok' in res) return res;
      return { ok: true, result: res };
    } catch (e) {
      return { ok: false, description: cleanStr((e && e.message) || e, 300) };
    }
  }

  async function downloadTelegramFileBuffer(fileId) {
    const token = typeof getBotToken === 'function' ? getBotToken() : process.env.BOT_TOKEN;
    const apiBase = (typeof getApiBase === 'function' ? getApiBase() : '') || 'https://api.telegram.org';
    const fileRes = await tgSafe('getFile', { file_id: fileId });
    if (!fileRes || !fileRes.ok || !fileRes.result || !fileRes.result.file_path) {
      return { ok: false, error: 'Не удалось получить файл через Telegram getFile.' };
    }
    const url = `${apiBase.replace(/\/+$/, '')}/file/bot${token}/${fileRes.result.file_path}`;
    try {
      const resp = await fetch(url);
      if (!resp.ok) {
        return { ok: false, error: `Ошибка скачивания файла (${resp.status}).` };
      }
      const arr = await resp.arrayBuffer();
      return { ok: true, buffer: Buffer.from(arr), filePath: fileRes.result.file_path };
    } catch (e) {
      return { ok: false, error: `Сетевая ошибка скачивания файла: ${cleanStr((e && e.message) || e, 160)}` };
    }
  }

  async function inspectTelegramDocument(doc, kind) {
    const fileSize = Number(doc.file_size || 0);
    const fileName = cleanStr(doc.file_name || 'file', 260);
    const mimeType = cleanStr(doc.mime_type || '', 120);

    if (fileSize > MAX_TG_DOCUMENT_BYTES) {
      return {
        ok: false,
        status: 'rejected',
        errors: [
          `Файл ${formatBytes(fileSize)} превышает лимит Telegram Bot API (50 МБ). Загрузите материалы через облачную папку (Google Drive / Яндекс Диск).`,
        ],
        warnings: [],
        meta: { fileSize, fileName, mimeType },
      };
    }

    if (fileSize > MAX_TG_GETFILE_BYTES) {
      if (kind === 'cover') {
        return {
          ok: false,
          status: 'rejected',
          errors: [`Обложка весит ${formatBytes(fileSize)}, максимум 20 МБ.`],
          warnings: [],
          meta: { fileSize, fileName, mimeType },
        };
      }
      return {
        ok: true,
        status: 'warning',
        errors: [],
        warnings: [
          `Файл ${formatBytes(fileSize)} > 20 МБ (лимит getFile). Оригинал сохранён без сжатия, технические параметры проверят модераторы.`,
        ],
        meta: { fileSize, fileName, mimeType, uninspectedLargeFile: true },
      };
    }

    const dl = await downloadTelegramFileBuffer(doc.file_id);
    if (!dl.ok) {
      return {
        ok: false,
        status: 'rejected',
        errors: [dl.error],
        warnings: [],
        meta: { fileSize, fileName, mimeType },
      };
    }

    if (kind === 'cover') {
      const check = validateCover(dl.buffer, fileName, fileSize);
      return {
        ok: check.ok,
        status: check.ok ? 'passed' : 'rejected',
        errors: check.ok ? [] : [check.error || 'Обложка не соответствует требованиям.'],
        warnings: [],
        meta: check.meta || {},
      };
    }
    if (kind === 'wav') {
      const check = validateWav(dl.buffer, fileName, fileSize);
      return {
        ok: check.ok,
        status: check.ok ? 'passed' : 'rejected',
        errors: check.ok ? [] : [check.error || 'WAV не соответствует требованиям.'],
        warnings: [],
        meta: check.meta || {},
      };
    }
    if (kind === 'proof') {
      const check = inspectImageProofBuffer(dl.buffer);
      return {
        ok: Boolean(check.valid),
        status: check.valid ? 'passed' : 'rejected',
        errors: check.valid ? [] : [check.reason || 'Допустимы только оригиналы PNG или JPG.'],
        warnings: [],
        meta: check,
      };
    }
    if (kind === 'videoshot') {
      const check = validateVideoShot(dl.buffer, fileName, fileSize);
      return {
        ok: check.ok,
        status: check.ok ? 'passed' : 'rejected',
        errors: check.ok ? [] : [check.error || 'Видео-шот не соответствует требованиям.'],
        warnings: [],
        meta: check.meta || {},
      };
    }

    return {
      ok: true,
      status: 'passed',
      errors: [],
      warnings: [],
      meta: { fileSize, fileName, mimeType },
    };
  }

  function formatV4ModerationCard(relRaw, user, uid) {
    const rel = normalizeRelease4(relRaw, db, uid, user);
    const st = rel.status || STATUS.ON_UPLOAD;
    const statusMap = {
      [STATUS.ON_UPLOAD]: '🟡 Ожидает модерации',
      [STATUS.PENDING]: '🟡 Ожидает модерации',
      [STATUS.APPROVED]: '🟢 Принята',
      [STATUS.ACCEPTED]: '🟢 Принята',
      [STATUS.PUBLISHED]: '🚀 Опубликована',
      [STATUS.NEED_FIX]: '🟡 Запрошены исправления',
      [STATUS.REJECTED]: '🔴 Отклонена',
    };
    const stLabel = statusMap[st] || '🟡 Ожидает модерации';

    const primaryArtist = rel.artists[0] || {};
    const extraArtists = rel.artists.slice(1).map((a) => a.stage_name).filter(Boolean);
    const artistsLines = [
      `Основной артист: <b>${escHtml(primaryArtist.stage_name || rel.nick || '—')}</b>`,
      primaryArtist.full_name ? `ФИО: ${escHtml(primaryArtist.full_name)}` : null,
      primaryArtist.yandex_url ? `Яндекс Музыка: ${escHtml(primaryArtist.yandex_url)}` : null,
      extraArtists.length ? `Со-исполнители: ${escHtml(extraArtists.join(', '))}` : null,
    ]
      .filter(Boolean)
      .join('\n');

    const byRole = (roleName) =>
      rel.contributors
        .filter((c) => Array.isArray(c.roles) && c.roles.includes(roleName))
        .map((c) => c.full_name)
        .join(', ');

    const composer = byRole('composer') || '—';
    const lyricist = byRole('lyricist') || '—';
    const producer = byRole('producer') || '—';
    const otherContrib = rel.contributors
      .filter((c) => Array.isArray(c.roles) && c.roles.some((r) => !['composer', 'lyricist', 'producer'].includes(r)))
      .map((c) => `${c.full_name} (${c.roles.join('/')})`)
      .join('; ');

    const trackLines = (rel.tracks || [])
      .map((t, idx) => {
        const sub = t.subname ? ` (${escHtml(t.subname)})` : '';
        const isrc = t.isrc ? escHtml(t.isrc) : 'ожидает присвоения';
        return [
          `${idx + 1}. <b>${escHtml(t.title || 'Без названия')}</b>${sub}`,
          `    Версия: ${escHtml(t.version || 'Original')}`,
          `    Explicit: ${t.explicit ? 'Да' : 'Нет'}`,
          `    Язык: ${escHtml(t.lang || rel.meta_lang || '—')}`,
          `    ISRC: ${isrc}`,
        ].join('\n');
      })
      .join('\n');

    const ai = rel.ai_usage || {};
    const mat = rel.materials || {};
    const proofsCount = Array.isArray(mat.proof_file_ids) ? mat.proof_file_ids.length : 0;
    const manifestProofs = (rel.files_manifest || []).filter((f) => f.file_type === 'proof').length;
    const hasProofs = proofsCount > 0 || manifestProofs > 0;
    const hasLyrics = Boolean(mat.lyrics_text || mat.lyrics_file_id || mat.ttml_file_id);
    const hasKaraoke = Boolean(mat.karaoke_file_id || (rel.files_manifest || []).some((f) => f.file_type === 'karaoke'));
    const hasVideoShot = Boolean(mat.videoshot_file_id || (rel.files_manifest || []).some((f) => f.file_type === 'videoshot'));

    const transferText =
      rel.transfer_method === 'cloud'
        ? `Облачная папка: ${escHtml(rel.cloud_url || rel.link || '—')}`
        : 'Загрузка непосредственно в Telegram.';

    const applicant = user && user.username ? `@${user.username}` : rel.tg || `id:${uid}`;
    const createdAt = rel.created_at
      ? new Date(rel.created_at).toLocaleString('ru-RU', { timeZone: 'Europe/Moscow' })
      : new Date().toLocaleString('ru-RU', { timeZone: 'Europe/Moscow' });

    const lines = [
      `${ce('music', '🎵')} <b>НОВАЯ ЗАЯВКА НА РЕЛИЗ</b>`,
      ``,
      `━━━━━━━━━━━━━━━━`,
      ``,
      `${ce('cube', '📀')} <b>РЕЛИЗ</b>`,
      `Название: <b>${escHtml(rel.name || '—')}</b>`,
      `Саб-название: ${escHtml(rel.subname || 'Original')}`,
      `Тип: ${escHtml(rel.type || 'Single')}`,
      `Дата выхода: ${escHtml(rel.date || '—')}`,
      `Жанр: ${escHtml(rel.genre || '—')}`,
      `Язык: ${escHtml(rel.meta_lang || 'Русский')}`,
      `Publisher: ${escHtml(rel.publisher || 'CXRNER MUSIC')}`,
      `Copyright: ${escHtml(rel.copyright_c || '—')} / ${escHtml(rel.copyright_p || '—')}`,
      ``,
      `${ce('profile', '👤')} <b>АРТИСТЫ</b>`,
      artistsLines,
      ``,
      `${ce('pencil', '✍️')} <b>АВТОРЫ</b>`,
      `Композитор: ${escHtml(composer)}`,
      `Автор слов: ${escHtml(lyricist)}`,
      `Продюсер: ${escHtml(producer)}`,
      otherContrib ? `Другие роли: ${escHtml(otherContrib)}` : null,
      ``,
      `${ce('sliders', '🎧')} <b>ТРЕКЛИСТ</b>`,
      ``,
      trackLines || '—',
      ``,
      `${ce('ai', '🤖')} <b>ИСПОЛЬЗОВАНИЕ ИИ</b>`,
      `Обработка: ${ai.processing ? 'Да' : 'Нет'}`,
      `Вокал: ${ai.vocals ? 'Да' : 'Нет'}`,
      `Создание бита: ${ai.beatmaking ? 'Да' : 'Нет'}`,
      `Полная генерация: ${ai.full_generation ? 'Да' : 'Нет'}`,
      ``,
      `${ce('stack', '📦')} <b>ДОПОЛНИТЕЛЬНЫЕ МАТЕРИАЛЫ</b>`,
      `Текст песни: ${hasLyrics ? 'Прикреплён' : 'Нет'}`,
      `Караоке: ${hasKaraoke ? 'Прикреплён' : 'Нет'}`,
      `Видео-шот: ${hasVideoShot ? 'Прикреплён' : 'Нет'}`,
      `Доказательства прав: ${hasProofs ? `Прикреплены (${Math.max(proofsCount, manifestProofs)})` : 'Нет'}`,
      ``,
      `${ce('folder', '📁')} <b>СПОСОБ ПЕРЕДАЧИ</b>`,
      transferText,
      ``,
      `━━━━━━━━━━━━━━━━`,
      ``,
      `${ce('profileOnline', '👤')} Заявитель: ${escHtml(applicant)}`,
      `${ce('tag', '🆔')} ID заявки: <code>${escHtml(rel.release_code || '#CM-0001')}</code>`,
      `${ce('calendar', '📅')} Дата подачи: ${escHtml(createdAt)}`,
      ``,
      `Статус: ${stLabel}`,
    ];

    if (rel.fix_reason) {
      lines.push(`⚠️ Причина возврата: ${escHtml(rel.fix_reason)}`);
    }
    if (rel.reject_reason) {
      lines.push(`❌ Причина отказа: ${escHtml(rel.reject_reason)}`);
    }

    return lines.filter((x) => x !== null).join('\n');
  }

  function moderationV4Keyboard(uid, idx, rel) {
    const idKey = `${uid}_${idx}`;
    const hasPendingOrFailed = Array.isArray(rel && rel.files_manifest)
      ? rel.files_manifest.some((f) => f.telegram_file_id && f.moderation_delivery_status !== 'delivered')
      : false;
    const rows = [
      [
        ebtn('Принять заявку', 'check', { callback_data: `d4_mod_accept_${idKey}`, style: 'success' }),
        ebtn('Запросить исправления', 'edit', { callback_data: `d4_mod_fix_${idKey}` }),
      ],
      [
        ebtn('Отклонить заявку', 'cross', { callback_data: `d4_mod_reject_${idKey}`, style: 'danger' }),
        ebtn('Данные релиза', 'cube', { callback_data: `d4_mod_dump_${idKey}` }),
      ],
    ];
    if (hasPendingOrFailed || (rel && rel.transfer_method === 'telegram')) {
      rows.push([ebtn('Повторно отправить файлы', 'repeat', { callback_data: `d4_mod_retry_${idKey}` })]);
    }
    return { inline_keyboard: rows };
  }

  function buildManifestCaption(rel, item) {
    const name = rel.name || 'Release';
    if (item.file_type === 'cover') {
      const dims = item.validation_meta && item.validation_meta.width
        ? `${item.validation_meta.width}×${item.validation_meta.height} JPG`
        : '3000×3000 JPG';
      return `🖼 <b>ОБЛОЖКА</b>\n${escHtml(name)}\n${dims}`;
    }
    if (item.file_type === 'wav') {
      const tIdx = Number(item.track_index || 0);
      const track = (rel.tracks || [])[tIdx] || {};
      const num = String(tIdx + 1).padStart(2, '0');
      const spec = item.validation_meta && item.validation_meta.sampleRate
        ? `${item.validation_meta.sampleRate} Hz / ${item.validation_meta.bitsPerSample} bit / ${item.validation_meta.channels === 2 ? 'Stereo' : `${item.validation_meta.channels}ch`}`
        : '44100 Hz / 16 bit / Stereo';
      return `🎧 <b>WAV - TRACK ${num}</b>\n${escHtml(track.title || name)}\n${spec}`;
    }
    if (item.file_type === 'proof') {
      return `🖥 <b>ДОКАЗАТЕЛЬСТВО АВТОРСТВА</b>\n${escHtml(name)}\n${escHtml(item.original_filename || 'Скриншот проекта')}`;
    }
    if (item.file_type === 'videoshot') {
      return `🎬 <b>ВИДЕО-ШОТ</b>\n${escHtml(name)}\n404×720 MP4 H.264`;
    }
    if (item.file_type === 'karaoke') {
      return `🎤 <b>КАРАОКЕ</b>\n${escHtml(name)}\n${escHtml(item.original_filename || '')}`;
    }
    return `📄 <b>ДОП. МАТЕРИАЛ</b>\n${escHtml(name)}\n${escHtml(item.original_filename || item.file_type)}`;
  }

  function buildOrderedDeliveryList(rel) {
    const manifest = Array.isArray(rel.files_manifest) ? rel.files_manifest : [];
    const order = { cover: 1, wav: 2, proof: 3, videoshot: 4, karaoke: 5, ttml: 6, lyrics: 7, snippet: 8, other: 9 };
    return [...manifest]
      .filter((item) => item.telegram_file_id || item.local_path || item.public_url)
      .sort((a, b) => {
        const oa = order[a.file_type] || 99;
        const ob = order[b.file_type] || 99;
        if (oa !== ob) return oa - ob;
        return Number(a.track_index || 0) - Number(b.track_index || 0);
      });
  }

  async function sendLocalDocumentToModeration(localPath, fileName, mimeType, caption, cardMsgId) {
    const fs = require('node:fs');
    if (!fs.existsSync(localPath)) return { ok: false, description: 'Локальный файл не найден на диске' };
    const token = typeof getBotToken === 'function' ? getBotToken() : process.env.BOT_TOKEN;
    const apiBase = ((typeof getApiBase === 'function' ? getApiBase() : '') || 'https://api.telegram.org').replace(/\/+$/, '');
    const buf = fs.readFileSync(localPath);
    const fd = new FormData();
    fd.append('chat_id', String(MOD_CHAT));
    fd.append('caption', caption);
    fd.append('parse_mode', 'HTML');
    if (cardMsgId) fd.append('reply_to_message_id', String(cardMsgId));
    fd.append('document', new Blob([buf], { type: mimeType || 'application/octet-stream' }), fileName || 'file.bin');
    try {
      const resp = await fetch(`${apiBase}/bot${token}/sendDocument`, { method: 'POST', body: fd });
      return await resp.json();
    } catch (e) {
      return { ok: false, description: cleanStr((e && e.message) || e, 300) };
    }
  }

  async function deliverV4FilesToModeration(rel, options = {}) {
    if (!MOD_CHAT) return { delivered: 0, failed: 0, skipped: 0, errors: ['MOD_CHAT is not configured'] };
    const cardMsgId = rel.moderation_card_message_id || options.cardMessageId || null;
    const onlyRetry = Boolean(options.onlyUndelivered);
    const items = buildOrderedDeliveryList(rel);

    let delivered = 0;
    let failed = 0;
    let skipped = 0;
    const errors = [];

    for (const item of items) {
      if (onlyRetry && item.moderation_delivery_status === 'delivered') {
        skipped += 1;
        continue;
      }
      if (!onlyRetry && item.moderation_delivery_status === 'delivered') {
        skipped += 1;
        continue;
      }

      const caption = buildManifestCaption(rel, item);
      const docSource = item.telegram_file_id || item.public_url;
      if (!docSource && !item.local_path) {
        item.moderation_delivery_status = 'failed';
        item.delivery_error = 'Отсутствует файл или ссылка';
        failed += 1;
        errors.push(item.delivery_error);
        continue;
      }

      let res;
      if (!item.telegram_file_id && item.local_path) {
        res = await sendLocalDocumentToModeration(item.local_path, item.original_filename, item.mime_type, caption, cardMsgId);
      } else {
        const payload = moderationPayload({
          document: docSource,
          caption,
          parse_mode: 'HTML',
          ...(cardMsgId ? { reply_to_message_id: cardMsgId } : {}),
        });
        res = await tgSafe('sendDocument', payload);
      }
      if (res && res.ok && res.result) {
        item.moderation_delivery_status = 'delivered';
        item.moderation_message_id = res.result.message_id;
        item.delivery_error = '';
        delivered += 1;
      } else {
        item.moderation_delivery_status = 'failed';
        item.delivery_error = cleanStr((res && res.description) || 'sendDocument error', 300);
        failed += 1;
        errors.push(`${item.file_type}: ${item.delivery_error}`);
      }
    }

    rel.files_delivery_summary = {
      delivered: items.filter((x) => x.moderation_delivery_status === 'delivered').length,
      failed: items.filter((x) => x.moderation_delivery_status === 'failed').length,
      total: items.length,
      updated_at: new Date().toISOString(),
    };
    saveDB();
    return { delivered, failed, skipped, errors };
  }

  async function syncV4ToSupabase(uid, rel, user) {
    if (typeof supabaseRequest !== 'function') return;
    if (typeof isSupabaseEnabled === 'function' && !isSupabaseEnabled()) return;
    try {
      const releaseRow = {
        release_code: rel.release_code,
        user_id: Number(uid),
        title: rel.name,
        subname: rel.subname || null,
        release_type: rel.type || 'Single',
        metadata_language: rel.meta_lang || 'Русский',
        release_date: rel.date || null,
        genre: rel.genre || null,
        music_publisher: rel.publisher || 'CXRNER MUSIC',
        copyright_c: rel.copyright_c || null,
        copyright_p: rel.copyright_p || null,
        upc: rel.upc || null,
        catalog_number: rel.catalog_number || null,
        transfer_method: rel.transfer_method || 'telegram',
        cloud_url: rel.cloud_url || null,
        status: rel.status || 'pending',
        locked: Boolean(rel.locked),
        source: rel.source || 'telegram',
        moderation_chat_message_id: rel.moderation_card_message_id || null,
        applicant_username: (user && user.username) || rel.tg || null,
        updated_at: new Date().toISOString(),
      };

      const res = await supabaseRequest('releases?on_conflict=release_code', {
        method: 'POST',
        headers: { Prefer: 'resolution=merge-duplicates,return=representation' },
        body: JSON.stringify([releaseRow]),
      });

      const savedRelease = Array.isArray(res && res.data) ? res.data[0] : null;
      if (!savedRelease || !savedRelease.id) return;
      const releaseUuid = savedRelease.id;

      // Tracks
      if (Array.isArray(rel.tracks) && rel.tracks.length) {
        await supabaseRequest(`release_tracks?release_id=eq.${releaseUuid}`, { method: 'DELETE' });
        await supabaseRequest('release_tracks', {
          method: 'POST',
          body: JSON.stringify(
            rel.tracks.map((t, i) => ({
              release_id: releaseUuid,
              track_number: Number(t.track_number || i + 1),
              title: t.title || 'Track',
              subname: t.subname || null,
              isrc: t.isrc || null,
              genre: t.genre || rel.genre || null,
              language: t.lang || rel.meta_lang || 'Русский',
              explicit: Boolean(t.explicit),
              has_vocals: t.has_vocals !== false,
              is_instrumental: Boolean(t.is_instrumental),
              version: t.version || 'Original',
              artists_json: t.artists || [],
            }))
          ),
        });
      }

      // Artists
      if (Array.isArray(rel.artists) && rel.artists.length) {
        await supabaseRequest(`release_artists?release_id=eq.${releaseUuid}`, { method: 'DELETE' });
        await supabaseRequest('release_artists', {
          method: 'POST',
          body: JSON.stringify(
            rel.artists.map((a, i) => ({
              release_id: releaseUuid,
              stage_name: a.stage_name || rel.nick,
              full_name: a.full_name || null,
              yandex_music_url: a.yandex_url || null,
              is_primary: i === 0 || Boolean(a.is_primary),
            }))
          ),
        });
      }

      // Contributors
      if (Array.isArray(rel.contributors) && rel.contributors.length) {
        await supabaseRequest(`release_contributors?release_id=eq.${releaseUuid}`, { method: 'DELETE' });
        await supabaseRequest('release_contributors', {
          method: 'POST',
          body: JSON.stringify(
            rel.contributors.map((c) => ({
              release_id: releaseUuid,
              full_name: c.full_name,
              roles: Array.isArray(c.roles) ? c.roles : [],
            }))
          ),
        });
      }

      // AI & Rights
      await supabaseRequest('release_ai_usage?on_conflict=release_id', {
        method: 'POST',
        headers: { Prefer: 'resolution=merge-duplicates' },
        body: JSON.stringify([{ release_id: releaseUuid, ...(rel.ai_usage || {}) }]),
      });

      await supabaseRequest('release_rights?on_conflict=release_id', {
        method: 'POST',
        headers: { Prefer: 'resolution=merge-duplicates' },
        body: JSON.stringify([{ release_id: releaseUuid, ...(rel.rights || {}) }]),
      });

      // Files manifest
      if (Array.isArray(rel.files_manifest) && rel.files_manifest.length) {
        await supabaseRequest(`release_files?release_id=eq.${releaseUuid}`, { method: 'DELETE' });
        await supabaseRequest('release_files', {
          method: 'POST',
          body: JSON.stringify(
            rel.files_manifest.map((f) => ({
              release_id: releaseUuid,
              track_number: f.track_index != null ? Number(f.track_index) + 1 : null,
              file_type: f.file_type,
              original_filename: f.original_filename || null,
              mime_type: f.mime_type || null,
              file_size: Number(f.file_size || 0),
              telegram_file_id: f.telegram_file_id || null,
              storage_path: f.storage_path || null,
              public_url: f.public_url || null,
              upload_method: f.upload_method || rel.transfer_method,
              validation_status: f.validation_status || 'pending',
              validation_meta: f.validation_meta || {},
              moderation_delivery_status: f.moderation_delivery_status || 'pending',
              moderation_message_id: f.moderation_message_id || null,
              delivery_error: f.delivery_error || null,
            }))
          ),
        });
      }
    } catch (e) {
      console.warn('[dist4] syncV4ToSupabase warning:', e.message);
    }
  }

  // ======================== TELEGRAM 6-STAGE WIZARD ========================

  function getSession(uid) {
    if (!db._d4sessions) db._d4sessions = {};
    return db._d4sessions[String(uid)] || null;
  }

  function setSession(uid, sess) {
    if (!db._d4sessions) db._d4sessions = {};
    if (!sess) delete db._d4sessions[String(uid)];
    else db._d4sessions[String(uid)] = sess;
    saveDB();
  }

  async function renderWizardMsg(chatId, sess, payload, editMsgId = null) {
    const body = {
      parse_mode: 'HTML',
      disable_web_page_preview: true,
      ...payload,
    };
    if (editMsgId) {
      const ed = await tgSafe('editMessageText', {
        chat_id: chatId,
        message_id: editMsgId,
        ...body,
      });
      if (ed && ed.ok) {
        if (sess) sess.lastPromptMsgId = editMsgId;
        return ed;
      }
      if (ed && /message is not modified/i.test(String(ed.description || ''))) {
        return ed;
      }
    }
    if (sess && sess.lastPromptMsgId) {
      await tgSafe('editMessageReplyMarkup', {
        chat_id: chatId,
        message_id: sess.lastPromptMsgId,
        reply_markup: { inline_keyboard: [] },
      });
    }
    const sent = await tgSafe('sendMessage', { chat_id: chatId, ...body });
    if (sess && sent && sent.ok && sent.result && sent.result.message_id) {
      sess.lastPromptMsgId = sent.result.message_id;
      saveDB();
    }
    return sent;
  }

  async function startV4ReleaseFlow(chatId, uid, user, existingIdx = null) {
    const uidKey = String(uid);
    if (existingIdx !== null && Array.isArray(db[uidKey]) && db[uidKey][existingIdx]) {
      const existing = normalizeRelease4(db[uidKey][existingIdx], db, uid, user);
      if (existing.locked && existing.status !== STATUS.NEED_FIX) {
        await tgSafe('sendMessage', {
          chat_id: chatId,
          text: '🔒 <b>Заявка заблокирована</b>\n\nРелиз находится на модерации. Изменения доступны только после решения модератора.',
          parse_mode: 'HTML',
        });
        return;
      }
      const sess = {
        step: 'preview',
        editingIdx: existingIdx,
        draft: existing,
      };
      setSession(uid, sess);
      await sendStage6Preview(chatId, uid, existing, sess);
      return;
    }

    const draft = createEmptyV4Draft(db, uid, user);
    draft.rights.is_verified_account = typeof isUserVerified === 'function' ? Boolean(isUserVerified(uid)) : false;
    const sess = { uid: String(uid), step: 'choose_transfer', editingIdx: null, draft };
    setSession(uid, sess);

    const welcomeText = [
      `${ce('music', '🎵')} <b>CXRNER MUSIC · ПОДАЧА РЕЛИЗА</b>`,
      `━━━━━━━━━━━━━━━━`,
      ``,
      `Заполнение займёт пару минут. Всё просто и по шагам:`,
      `1️⃣ Название, дата, жанр и обложка`,
      `2️⃣ Трек (WAV) и настройки`,
      `3️⃣ Артист и авторы`,
      `4️⃣ ИИ и скриншот проекта (если нужно)`,
      `5️⃣ Подтверждение и отправка`,
      ``,
      `<blockquote>📁 <b>Как тебе удобнее передать файлы?</b>\n• <b>Прямо в Telegram</b> — отправишь обложку (JPG 3000×3000), WAV и скриншоты сюда как <b>Файл (Документ)</b>.\n• <b>Ссылкой на облако</b> — скинешь ссылку на папку Яндекс Диска или Google Drive со всеми файлами.</blockquote>`,
    ].join('\n');

    await renderWizardMsg(chatId, sess, {
      text: welcomeText,
      reply_markup: {
        inline_keyboard: [
          [ebtn('Отправлю файлы сюда в Telegram', 'upload', { callback_data: 'd4_mode_tg', style: 'primary' })],
          [ebtn('Отправлю ссылкой на облако', 'cloud', { callback_data: 'd4_mode_cloud' })],
          [ebtn('Отмена', 'cross', { callback_data: 'd4_cancel', style: 'danger' })],
        ],
      },
    });
  }

  async function sendStage1Prompt(chatId, sess, editMsgId = null) {
    const d = sess.draft;
    const head = `${ce('cube', '📀')} <b>Шаг 1 из 5 · О релизе</b>\n━━━━━━━━━━━━━━━━\n\n`;
    if (sess.step === 's1_type') {
      return renderWizardMsg(chatId, sess, {
        text: `${head}Что выпускаем?\n\n<blockquote><b>Single</b> — 1 трек · <b>EP</b> — 2–6 треков · <b>Album</b> — от 7 треков</blockquote>`,
        reply_markup: {
          inline_keyboard: [
            [
              ebtn('Single (1 трек)', 'music', { callback_data: 'd4_type_Single' }),
              ebtn('EP', 'stack', { callback_data: 'd4_type_EP' }),
              ebtn('Album', 'cube', { callback_data: 'd4_type_Album' }),
            ],
            [ebtn('Отмена', 'cross', { callback_data: 'd4_cancel', style: 'danger' })],
          ],
        },
      }, editMsgId);
    }
    if (sess.step === 's1_name') {
      return renderWizardMsg(chatId, sess, {
        text: `${head}${ce('music', '🎵')} Напиши <b>название релиза</b>:\n\n<blockquote>Например: <code>Cyber Pulse</code> (без слов Remix / Slowed — это спросим следующим шагом).</blockquote>`,
      }, editMsgId);
    }
    if (sess.step === 's1_subname') {
      return renderWizardMsg(chatId, sess, {
        text: `${head}${ce('sparkles', '✨')} Есть приписка к названию? (необязательно)\n\n<blockquote>Например: <i>Remix, Slowed, Speed Up, feat. Ник</i>. Если это обычный трек — жми кнопку ниже.</blockquote>`,
        reply_markup: { inline_keyboard: [[ebtn('Нет, обычная версия', 'forward', { callback_data: 'd4_skip_subname' })]] },
      }, editMsgId);
    }
    if (sess.step === 's1_lang') {
      return renderWizardMsg(chatId, sess, {
        text: `${head}${ce('globe', '🌐')} На каком языке название и текст песни?`,
        reply_markup: {
          inline_keyboard: [
            [
              { text: '🇷🇺 Русский', callback_data: 'd4_lang_Русский' },
              { text: '🇬🇧 Английский', callback_data: 'd4_lang_English' },
              ebtn('Без слов', 'music', { callback_data: 'd4_lang_Instrumental' }),
            ],
          ],
        },
      }, editMsgId);
    }
    if (sess.step === 's1_date') {
      return renderWizardMsg(chatId, sess, {
        text: `${head}${ce('calendar', '📅')} Напиши желаемую <b>дату выхода</b>:\n\n<blockquote>Формат: <code>ДД.ММ.ГГГГ</code> (например, <code>23.02.2027</code>). Лучше минимум за 5–7 дней до релиза.</blockquote>`,
      }, editMsgId);
    }
    if (sess.step === 's1_genre') {
      return renderWizardMsg(chatId, sess, {
        text: `${head}${ce('tag', '🎸')} Выбери жанр кнопкой или <b>напиши свой жанр</b> сообщением в чат:`,
        reply_markup: {
          inline_keyboard: [
            [
              { text: 'Phonk', callback_data: 'd4_genre_Phonk' },
              { text: 'Hip-Hop / Rap', callback_data: 'd4_genre_Hip-Hop / Rap' },
              { text: 'Trap', callback_data: 'd4_genre_Trap' },
            ],
            [
              { text: 'Pop', callback_data: 'd4_genre_Pop' },
              { text: 'Electronic', callback_data: 'd4_genre_Electronic' },
              { text: 'Hyperpop', callback_data: 'd4_genre_Hyperpop' },
            ],
          ],
        },
      }, editMsgId);
    }
    if (sess.step === 's1_cover') {
      if (d.transfer_method === 'cloud') {
        if (d.type === 'Single' && d.tracks.length === 0) {
          sess.currentTrack = {
            title: d.name || 'Track 1',
            subname: d.subname || '',
            version: d.subname || 'Original',
            genre: d.genre,
            lang: d.meta_lang,
            explicit: false,
            has_vocals: true,
            is_instrumental: false,
            artists: [],
          };
          sess.step = 's2_track_flags';
        } else {
          sess.step = 's2_track_title';
        }
        saveDB();
        return sendStage2Prompt(chatId, sess, editMsgId);
      }
      return renderWizardMsg(chatId, sess, {
        text: [
          `${head}${ce('photo', '🖼')} Отправь <b>обложку релиза как ДОКУМЕНТ (Файл)</b>`,
          ``,
          `<blockquote>${ce('warn', '⚠️')} <b>Технические требования:</b>\n• Формат: <b>JPG</b>\n• Разрешение: ровно <b>3000×3000 px</b>\n• Размер: до <b>20 МБ</b>\n• Отправляй через скрепку → <b>Файл</b>, чтобы Telegram не сжал картинку.</blockquote>`,
        ].join('\n'),
      }, editMsgId);
    }
  }

  async function sendStage2Prompt(chatId, sess, editMsgId = null, uidFallback = null) {
    const d = sess.draft;
    const uid = uidFallback || (sess.uid ? sess.uid : '');
    const tNum = (d.tracks || []).length + 1;
    const head = `${ce('music', '🎧')} <b>Шаг 2 из 5 · Треклист (${escHtml(d.type)})</b>\n━━━━━━━━━━━━━━━━\n\n`;

    if (sess.step === 's2_menu') {
      const list = d.tracks.length
        ? d.tracks.map((t, i) => `<b>${i + 1}.</b> ${escHtml(t.title)} <i>(${escHtml(t.version)})</i> ${t.explicit ? '🔞' : ''} ${t.wav_file_id ? '· ✅ WAV' : ''}`).join('\n')
        : '<i>Пока нет добавленных треков.</i>';
      const canAddMore = d.type !== 'Single' || d.tracks.length === 0;
      return renderWizardMsg(chatId, sess, {
        text: `${head}${list}`,
        reply_markup: {
          inline_keyboard: [
            ...(canAddMore ? [[ebtn(`Добавить трек №${tNum}`, 'plus', { callback_data: 'd4_add_track' })]] : []),
            ...(d.tracks.length > 0 ? [[ebtn('Далее: Артисты и авторы →', 'profile', { callback_data: 'd4_to_s3', style: 'primary' })]] : []),
          ],
        },
      }, editMsgId);
    }
    if (sess.step === 's2_track_title') {
      return renderWizardMsg(chatId, sess, {
        text: `${head}${ce('musicAdd', '🎵')} <b>Трек №${tNum}</b>\nНапиши <b>название трека</b>:`,
        reply_markup: d.name && tNum === 1 ? { inline_keyboard: [[ebtn(`Совпадает: ${d.name}`, 'music', { callback_data: 'd4_track_same_name' })]] } : undefined,
      }, editMsgId);
    }
    if (sess.step === 's2_track_version') {
      return renderWizardMsg(chatId, sess, {
        text: `${head}${ce('sliders', '🎛')} Выбери <b>версию трека</b> для <b>«${escHtml((sess.currentTrack && sess.currentTrack.title) || '')}»</b>:`,
        reply_markup: {
          inline_keyboard: [
            [
              { text: 'Original', callback_data: 'd4_tver_Original' },
              { text: 'Remix', callback_data: 'd4_tver_Remix' },
              { text: 'Slowed', callback_data: 'd4_tver_Slowed' },
            ],
            [
              { text: 'Speed Up', callback_data: 'd4_tver_Speed Up' },
              { text: 'Instrumental', callback_data: 'd4_tver_Instrumental' },
            ],
          ],
        },
      }, editMsgId);
    }
    if (sess.step === 's2_track_flags') {
      const ct = sess.currentTrack || {};
      return renderWizardMsg(chatId, sess, {
        text: [
          `${head}${ce('switches', '⚙️')} <b>Параметры трека «${escHtml(ct.title || '')}»</b>`,
          ``,
          `${ct.explicit ? ce('explicit18', '🔞') : ce('explicitOff', '✅')} Ненормативная лексика (18+): <b>${ct.explicit ? 'Да' : 'Нет'}</b>`,
          `${ce('mic', '🎤')} Наличие вокала: <b>${ct.has_vocals !== false ? 'Да' : 'Нет'}</b>`,
          `${ce('sliders', '🎹')} Инструментальная версия: <b>${ct.is_instrumental ? 'Да' : 'Нет'}</b>`,
          ``,
          `<i>Нажимай на кнопки для переключения — сообщение обновится прямо здесь.</i>`,
        ].join('\n'),
        reply_markup: {
          inline_keyboard: [
            [ebtn(`Explicit (мат): ${ct.explicit ? 'Да' : 'Нет'}`, ct.explicit ? 'explicit18' : 'explicitOff', { callback_data: 'd4_tf_explicit' })],
            [ebtn(`Есть вокал: ${ct.has_vocals !== false ? 'Да' : 'Нет'}`, 'mic', { callback_data: 'd4_tf_vocals' })],
            [ebtn(`Инструментал: ${ct.is_instrumental ? 'Да' : 'Нет'}`, 'sliders', { callback_data: 'd4_tf_inst' })],
            [ebtn('Далее (WAV-файл) →', 'check', { callback_data: 'd4_tf_done', style: 'success' })],
          ],
        },
      }, editMsgId);
    }
    if (sess.step === 's2_track_wav') {
      if (d.transfer_method === 'cloud') {
        d.tracks.push({ ...(sess.currentTrack || {}), track_number: d.tracks.length + 1 });
        sess.currentTrack = null;
        if (d.type === 'Single') {
          sess.step = 's3_menu';
          saveDB();
          return sendStage3Prompt(chatId, uid, sess, editMsgId);
        }
        sess.step = 's2_menu';
        saveDB();
        return sendStage2Prompt(chatId, sess, editMsgId);
      }
      return renderWizardMsg(chatId, sess, {
        text: [
          `${head}${ce('musicDownload', '🎧')} Отправь <b>WAV-файл для трека «${escHtml((sess.currentTrack && sess.currentTrack.title) || '')}»</b> как <b>ДОКУМЕНТ</b>`,
          ``,
          `<blockquote>${ce('warn', '⚠️')} <b>Требования к аудио:</b>\n• Формат: <b>WAV (PCM)</b>\n• Частота: <b>44100 Hz</b>\n• Разрядность: <b>16 bit</b>\n• Каналы: <b>Stereo</b></blockquote>`,
        ].join('\n'),
      }, editMsgId);
    }
  }

  async function sendStage3Prompt(chatId, uid, sess, editMsgId = null) {
    const d = sess.draft;
    const dir = getDirectory(uid);
    const head = `${ce('profile', '👤')} <b>CXRNER MUSIC 4.0</b> · <i>Этап 3 из 6 — Артисты и авторы</i>\n━━━━━━━━━━━━━━━━\n\n`;

    if (sess.step === 's3_menu') {
      const aList = d.artists.length
        ? d.artists.map((a, i) => `<b>${i + 1}.</b> ${escHtml(a.stage_name)}${a.full_name ? ` <i>(${escHtml(a.full_name)})</i>` : ''}`).join('\n')
        : '<i>Не добавлены</i>';
      const cList = d.contributors.length
        ? d.contributors.map((c) => `• ${escHtml(c.full_name)} <i>[${escHtml((c.roles || []).join(', '))}]</i>`).join('\n')
        : '<i>Не добавлены</i>';
      const rows = [
        [ebtn('Добавить исполнителя', 'profile', { callback_data: 'd4_add_artist' })],
        [ebtn('Добавить автора (композитор / слова / продюсер)', 'pencil', { callback_data: 'd4_add_contrib' })],
      ];
      if (d.artists.length > 0 && d.contributors.length === 0) {
        rows.push([ebtn('Я — единственный автор (заполнить автоматически)', 'lightning', { callback_data: 'd4_contrib_same_as_artist', style: 'success' })]);
      }
      if (d.artists.length > 0 && d.contributors.length > 0) {
        rows.push([ebtn('Далее: ИИ и скриншот →', 'sparkles', { callback_data: 'd4_to_s4', style: 'primary' })]);
      } else if (d.artists.length > 0) {
        rows.push([ebtn('Пропустить авторов → Далее', 'forward', { callback_data: 'd4_to_s4' })]);
      }
      return renderWizardMsg(chatId, sess, {
        text: `${head}<b>Исполнители:</b>\n${aList}\n\n<b>Авторы:</b>\n${cList}`,
        reply_markup: { inline_keyboard: rows },
      }, editMsgId);
    }

    if (sess.step === 's3_pick_artist') {
      const rows = (dir.artists || []).slice(0, 6).map((a, idx) => [
        { text: `⭐ ${a.stage_name}`, callback_data: `d4_use_artist_${idx}` },
      ]);
      rows.push([{ text: '➕ Ввести нового артиста', callback_data: 'd4_new_artist' }]);
      rows.push([{ text: '⬅️ Назад', callback_data: 'd4_to_s3' }]);
      return renderWizardMsg(chatId, sess, {
        text: `${head}Выберите артиста из вашего справочника или добавьте нового:`,
        reply_markup: { inline_keyboard: rows },
      }, editMsgId);
    }

    if (sess.step === 's3_pick_contrib') {
      const rows = (dir.contributors || []).slice(0, 6).map((c, idx) => [
        { text: `✍️ ${c.full_name} (${(c.roles || []).join('/')})`, callback_data: `d4_use_contrib_${idx}` },
      ]);
      rows.push([{ text: '➕ Ввести нового автора', callback_data: 'd4_new_contrib' }]);
      rows.push([{ text: '⬅️ Назад', callback_data: 'd4_to_s3' }]);
      return renderWizardMsg(chatId, sess, {
        text: `${head}Выберите автора из вашего справочника или добавьте нового:`,
        reply_markup: { inline_keyboard: rows },
      }, editMsgId);
    }
  }

  async function sendStage4Prompt(chatId, sess, editMsgId = null) {
    const d = sess.draft;
    const ai = d.ai_usage || {};
    const mat = d.materials || {};
    const proofsCount = (mat.proof_file_ids || []).length;
    const head = `${ce('ai', '🤖')} <b>CXRNER MUSIC 4.0</b> · <i>Этап 4 из 6 — ИИ и материалы</i>\n━━━━━━━━━━━━━━━━\n\n`;

    const text = [
      `${head}Отметьте использование ИИ и прикрепите дополнительные материалы:`,
      ``,
      `• Доказательства авторства (DAW): <b>${proofsCount} шт.</b>${!d.rights.is_verified_account ? ' <i>(обязательно)</i>' : ''}`,
      `• Текст песни: <b>${mat.lyrics_text ? '✅ Добавлен' : 'Нет'}</b>`,
      `• Караоке / TTML: <b>${mat.karaoke_file_id || mat.ttml_file_id ? '✅ Прикреплён' : 'Нет'}</b>`,
      `• Видео-шот (404×720 MP4): <b>${mat.videoshot_file_id ? '✅ Прикреплён' : 'Нет'}</b>`,
    ].join('\n');

    return renderWizardMsg(chatId, sess, {
      text,
      reply_markup: {
        inline_keyboard: [
          [
            { text: `${ai.processing ? '✅' : '⬜️'} Обработка ИИ`, callback_data: 'd4_ai_processing' },
            { text: `${ai.vocals ? '✅' : '⬜️'} Вокал ИИ`, callback_data: 'd4_ai_vocals' },
          ],
          [
            { text: `${ai.beatmaking ? '✅' : '⬜️'} Бит ИИ`, callback_data: 'd4_ai_beatmaking' },
            { text: `${ai.full_generation ? '✅' : '⬜️'} Полная генерация`, callback_data: 'd4_ai_full_generation' },
          ],
          [
            ebtn('Скриншот DAW', 'photo', { callback_data: 'd4_mat_proof' }),
            ebtn('Текст песни', 'docLines', { callback_data: 'd4_mat_lyrics' }),
          ],
          [
            ebtn('Видео-шот (MP4)', 'video', { callback_data: 'd4_mat_videoshot' }),
            ebtn('Караоке / TTML', 'mic', { callback_data: 'd4_mat_karaoke' }),
          ],
          [ebtn('Далее: Права и подтверждения →', 'shieldCheck', { callback_data: 'd4_to_s5', style: 'primary' })],
        ],
      },
    }, editMsgId);
  }

  async function sendStage5Prompt(chatId, sess, editMsgId = null) {
    const r = sess.draft.rights || {};
    const head = `${ce('shieldCheck', '⚖️')} <b>Шаг 5 · Подтверждение прав</b>\n━━━━━━━━━━━━━━━━\n\n`;
    return renderWizardMsg(chatId, sess, {
      text: [
        `${head}Перед отправкой на модерацию подтверди, что:`,
        `• У тебя есть права на музыку, бит и обложку;`,
        `• Материалы не нарушают чужие авторские права;`,
        `• Ты согласен с условиями загрузки CXRNER MUSIC.`,
      ].join('\n'),
      reply_markup: {
        inline_keyboard: [
          [ebtn('Да, всё подтверждаю → Предпросмотр', 'check', { callback_data: 'd4_r_confirm_go', style: 'success' })],
          [{ text: '⬅️ Назад к материалам', callback_data: 'd4_to_s4' }],
        ],
      },
    }, editMsgId);
  }

  async function sendStage6Preview(chatId, uid, draft, sess = null, editMsgId = null) {
    const user = { username: (draft.tg || '').replace(/^@/, '') };
    const card = formatV4ModerationCard(draft, user, uid);
    return renderWizardMsg(chatId, sess, {
      text: `${ce('docLines', '📋')} <b>CXRNER MUSIC 4.0</b> · <i>Этап 6 из 6 — Предпросмотр</i>\n━━━━━━━━━━━━━━━━\n\n${card}`,
      reply_markup: {
        inline_keyboard: [
          [
            ebtn('Изменить инфо', 'edit', { callback_data: 'd4_edit_info' }),
            ebtn('Изменить файлы', 'folder', { callback_data: 'd4_edit_files' }),
          ],
          [ebtn('Отправить на модерацию', 'send', { callback_data: 'd4_submit_final', style: 'success' })],
          [ebtn('Отменить заявку', 'cross', { callback_data: 'd4_cancel', style: 'danger' })],
        ],
      },
    }, editMsgId);
  }

  async function handleV4Message(msg) {
    const uid = msg.from && msg.from.id;
    const chatId = msg.chat && msg.chat.id;
    if (!uid || !chatId) return false;

    const sess = getSession(uid);
    if (!sess) return false;
    const d = sess.draft;
    const txt = cleanStr(msg.text || msg.caption || '', 2000);
    const doc = msg.document || msg.audio || msg.video;
    if (txt && txt.startsWith('/') && !doc && !msg.photo) {
      if (txt === '/cancel' || txt.startsWith('/start')) setSession(uid, null);
      return false;
    }

    // Reject compressed photos when expecting Document uploads
    if (msg.photo && ['s1_cover', 's4_proof', 's4_menu'].includes(sess.step)) {
      await tgSafe('sendMessage', {
        chat_id: chatId,
        text: '⚠️ Ты отправил сжатое <b>Фото</b>! Прикрепи файл через скрепку → <b>Файл (Документ)</b>, чтобы качество не сжалось.',
        parse_mode: 'HTML',
      });
      return true;
    }

    // Handle Document / Audio upload steps
    if (doc) {
      if (sess.step === 's1_cover') {
        const check = await inspectTelegramDocument(doc, 'cover');
        if (!check.ok) {
          await tg('sendMessage', {
            chat_id: chatId,
            text: `❌ <b>Обложка не принята:</b>\n${check.errors.map((e) => `• ${escHtml(e)}`).join('\n')}\n\nЗагрузите исправленный JPG 3000×3000 px до 20 МБ как Документ.`,
            parse_mode: 'HTML',
          });
          return true;
        }
        d.cover_file_id = doc.file_id;
        d.cover_file_name = cleanStr(doc.file_name || 'cover.jpg', 260);
        d.cover_file_size = Number(doc.file_size || 0);
        upsertManifestItem(d, {
          id: 'cover',
          file_type: 'cover',
          original_filename: d.cover_file_name,
          mime_type: doc.mime_type || 'image/jpeg',
          file_size: d.cover_file_size,
          telegram_file_id: doc.file_id,
          upload_method: 'telegram',
          validation_status: check.status,
          validation_meta: check.meta,
        });
        await tgSafe('sendMessage', {
          chat_id: chatId,
          text: `${ce('check', '✅')} <b>Обложка принята</b> (${check.meta.width}×${check.meta.height} JPG, ${formatBytes(d.cover_file_size)}).`,
          parse_mode: 'HTML',
        });
        if (d.type === 'Single' && d.tracks.length === 0) {
          sess.currentTrack = {
            title: d.name || 'Track 1',
            subname: d.subname || '',
            version: d.subname || 'Original',
            genre: d.genre,
            lang: d.meta_lang,
            explicit: false,
            has_vocals: true,
            is_instrumental: false,
            artists: [],
          };
          sess.step = 's2_track_flags';
        } else {
          sess.step = 's2_menu';
        }
        saveDB();
        await sendStage2Prompt(chatId, sess);
        return true;
      }

      if (sess.step === 's2_track_wav') {
        const check = await inspectTelegramDocument(doc, 'wav');
        if (!check.ok) {
          await tg('sendMessage', {
            chat_id: chatId,
            text: `❌ <b>WAV-файл не принят:</b>\n${check.errors.map((e) => `• ${escHtml(e)}`).join('\n')}\n\nОтправьте WAV (44100 Hz / 16 bit / Stereo) как Документ.`,
            parse_mode: 'HTML',
          });
          return true;
        }
        const tIdx = d.tracks.length;
        const ct = sess.currentTrack || { title: d.name || `Track ${tIdx + 1}`, version: 'Original' };
        ct.track_number = tIdx + 1;
        ct.wav_file_id = doc.file_id;
        ct.wav_file_name = cleanStr(doc.file_name || `track_${tIdx + 1}.wav`, 260);
        ct.wav_file_size = Number(doc.file_size || 0);
        d.tracks.push(ct);
        upsertManifestItem(d, {
          id: `wav_${tIdx}`,
          file_type: 'wav',
          track_index: tIdx,
          original_filename: ct.wav_file_name,
          mime_type: doc.mime_type || 'audio/wav',
          file_size: ct.wav_file_size,
          telegram_file_id: doc.file_id,
          upload_method: 'telegram',
          validation_status: check.status,
          validation_meta: check.meta,
        });
        sess.currentTrack = null;
        const warnNote = check.warnings.length ? `\n⚠️ ${check.warnings.join('; ')}` : '';
        await tgSafe('sendMessage', {
          chat_id: chatId,
          text: `${ce('check', '✅')} <b>WAV для трека «${escHtml(ct.title)}» принят.</b>${warnNote}`,
          parse_mode: 'HTML',
        });
        if (d.type === 'Single') {
          sess.step = 's3_menu';
          saveDB();
          await sendStage3Prompt(chatId, uid, sess);
        } else {
          sess.step = 's2_menu';
          saveDB();
          await sendStage2Prompt(chatId, sess);
        }
        return true;
      }

      if (sess.step === 's4_proof' || sess.step === 's4_menu') {
        const check = await inspectTelegramDocument(doc, 'proof');
        if (!check.ok) {
          await tg('sendMessage', {
            chat_id: chatId,
            text: `❌ Скриншот не принят: ${check.errors.join('; ')}. Отправьте PNG или JPG как Документ.`,
          });
          return true;
        }
        const pIdx = (d.materials.proof_file_ids || []).length;
        d.materials.proof_file_ids.push(doc.file_id);
        upsertManifestItem(d, {
          id: `proof_${pIdx}`,
          file_type: 'proof',
          original_filename: cleanStr(doc.file_name || `proof_${pIdx + 1}.png`, 260),
          mime_type: doc.mime_type || 'image/png',
          file_size: Number(doc.file_size || 0),
          telegram_file_id: doc.file_id,
          upload_method: 'telegram',
          validation_status: check.status,
          validation_meta: check.meta,
        });
        saveDB();
        await tgSafe('sendMessage', {
          chat_id: chatId,
          text: `${ce('check', '✅')} <b>Скриншот проекта #${pIdx + 1} принят!</b>\n\nМожешь отправить ещё скриншот или нажать кнопку ниже, чтобы продолжить.`,
          parse_mode: 'HTML',
          reply_markup: {
            inline_keyboard: [
              [ebtn('Продолжить дальше →', 'check', { callback_data: 'd4_to_s5', style: 'success' })],
              [ebtn('Назад к Этапу 4', 'back', { callback_data: 'd4_to_s4' })],
            ],
          },
        });
        return true;
      }

      if (sess.step === 's4_videoshot') {
        const check = await inspectTelegramDocument(doc, 'videoshot');
        if (!check.ok) {
          await tg('sendMessage', {
            chat_id: chatId,
            text: `❌ <b>Видео-шот не принят:</b>\n${check.errors.map((e) => `• ${escHtml(e)}`).join('\n')}`,
            parse_mode: 'HTML',
          });
          return true;
        }
        d.materials.videoshot_file_id = doc.file_id;
        upsertManifestItem(d, {
          id: 'videoshot',
          file_type: 'videoshot',
          original_filename: cleanStr(doc.file_name || 'videoshot.mp4', 260),
          mime_type: doc.mime_type || 'video/mp4',
          file_size: Number(doc.file_size || 0),
          telegram_file_id: doc.file_id,
          upload_method: 'telegram',
          validation_status: check.status,
          validation_meta: check.meta,
        });
        sess.step = 's4_menu';
        saveDB();
        await tg('sendMessage', { chat_id: chatId, text: '✅ Видео-шот принят.' });
        await sendStage4Prompt(chatId, sess);
        return true;
      }

      if (sess.step === 's4_karaoke') {
        d.materials.karaoke_file_id = doc.file_id;
        upsertManifestItem(d, {
          id: 'karaoke',
          file_type: 'karaoke',
          original_filename: cleanStr(doc.file_name || 'karaoke.ttml', 260),
          mime_type: doc.mime_type || 'application/octet-stream',
          file_size: Number(doc.file_size || 0),
          telegram_file_id: doc.file_id,
          upload_method: 'telegram',
          validation_status: 'passed',
        });
        sess.step = 's4_menu';
        saveDB();
        await tg('sendMessage', { chat_id: chatId, text: '✅ Караоке / TTML файл принят.' });
        await sendStage4Prompt(chatId, sess);
        return true;
      }

      await tgSafe('sendMessage', {
        chat_id: chatId,
        text: '⚠️ На этом шаге ожидается текстовый ответ или выбор кнопкой, а не файл.',
      });
      return true;
    }

    // Text steps
    if (!txt) return true;

    if (sess.step === 'cloud_url') {
      if (!isCloudUrl(txt)) {
        await tg('sendMessage', {
          chat_id: chatId,
          text: '❌ Некорректный URL. Отправьте полную ссылку на Google Drive или Яндекс Диск (начинается с <code>https://</code>).',
          parse_mode: 'HTML',
        });
        return true;
      }
      d.cloud_url = txt;
      d.link = txt;
      sess.step = 's1_type';
      saveDB();
      await tg('sendMessage', {
        chat_id: chatId,
        text: '✅ Ссылка сохранена. <b>Важно:</b> убедитесь, что доступ к папке открыт («Просмотр по ссылке»), чтобы модераторы смогли скачать файлы.',
        parse_mode: 'HTML',
      });
      await sendStage1Prompt(chatId, sess);
      return true;
    }

    if (sess.step === 's1_name') {
      d.name = cleanStr(txt, 200);
      sess.step = 's1_subname';
      saveDB();
      await sendStage1Prompt(chatId, sess);
      return true;
    }
    if (sess.step === 's1_subname') {
      d.subname = txt === '.' ? '' : cleanStr(txt, 120);
      sess.step = 's1_lang';
      saveDB();
      await sendStage1Prompt(chatId, sess);
      return true;
    }
    if (sess.step === 's1_lang') {
      d.meta_lang = cleanStr(txt, 60);
      sess.step = 's1_date';
      saveDB();
      await sendStage1Prompt(chatId, sess);
      return true;
    }
    if (sess.step === 's1_date') {
      d.date = cleanStr(txt, 40);
      sess.step = 's1_genre';
      saveDB();
      await sendStage1Prompt(chatId, sess);
      return true;
    }
    if (sess.step === 's1_genre') {
      d.genre = cleanStr(txt, 100);
      d.publisher = 'CXRNER MUSIC';
      sess.step = 's1_cover';
      saveDB();
      await sendStage1Prompt(chatId, sess);
      return true;
    }

    if (sess.step === 's2_track_title') {
      sess.currentTrack = {
        title: cleanStr(txt, 200),
        subname: '',
        version: 'Original',
        genre: d.genre,
        lang: d.meta_lang,
        explicit: false,
        has_vocals: true,
        is_instrumental: false,
        artists: d.artists.map((a) => a.stage_name),
      };
      sess.step = 's2_track_version';
      saveDB();
      await sendStage2Prompt(chatId, sess);
      return true;
    }

    if (sess.step === 's3_artist_stage') {
      sess.tempArtist = { stage_name: cleanStr(txt, 120), full_name: '', yandex_url: '', is_primary: d.artists.length === 0 };
      sess.step = 's3_artist_fio';
      saveDB();
      await renderWizardMsg(chatId, sess, {
        text: `${ce('profile', '👤')} <b>Исполнитель: ${escHtml(sess.tempArtist.stage_name)}</b>\n━━━━━━━━━━━━━━━━\n\nНапиши <b>настоящее ФИО</b> исполнителя (как в паспорте):`,
      });
      return true;
    }
    if (sess.step === 's3_artist_fio') {
      sess.tempArtist.full_name = cleanStr(txt, 160);
      sess.step = 's3_artist_yandex';
      saveDB();
      await renderWizardMsg(chatId, sess, {
        text: `${ce('link', '🔗')} <b>Карточка в Яндекс Музыке</b>\n━━━━━━━━━━━━━━━━\n\nОтправь <b>ссылку на карточку артиста</b> или нажми кнопку ниже, если карточки ещё нет:`,
        reply_markup: { inline_keyboard: [[ebtn('Создать новую карточку', 'newBadge', { callback_data: 'd4_artist_newcard', style: 'primary' })]] },
      });
      return true;
    }
    if (sess.step === 's3_artist_yandex') {
      sess.tempArtist.yandex_url = cleanStr(txt, 500);
      d.artists.push(sess.tempArtist);
      saveArtistToDirectory(uid, sess.tempArtist);
      sess.tempArtist = null;
      sess.step = 's3_menu';
      saveDB();
      await sendStage3Prompt(chatId, uid, sess);
      return true;
    }

    if (sess.step === 's3_contrib_fio') {
      sess.tempContrib = { full_name: cleanStr(txt, 160), roles: [] };
      sess.step = 's3_contrib_roles';
      saveDB();
      await renderWizardMsg(chatId, sess, {
        text: `${ce('pencil', '✍️')} <b>Роли автора: ${escHtml(sess.tempContrib.full_name)}</b>\n━━━━━━━━━━━━━━━━\n\nОтметь одну или несколько ролей:`,
        reply_markup: {
          inline_keyboard: [
            [
              ebtn('Композитор', 'music', { callback_data: 'd4_crole_composer' }),
              ebtn('Автор слов', 'pencil', { callback_data: 'd4_crole_lyricist' }),
            ],
            [
              ebtn('Продюсер', 'sliders', { callback_data: 'd4_crole_producer' }),
              ebtn('Сохранить автора', 'check', { callback_data: 'd4_crole_save', style: 'success' }),
            ],
          ],
        },
      });
      return true;
    }

    if (sess.step === 's4_lyrics') {
      d.materials.lyrics_text = cleanStr(txt, 4000);
      sess.step = 's4_menu';
      saveDB();
      await tgSafe('sendMessage', { chat_id: chatId, text: `${ce('check', '✅')} Текст песни сохранён.`, parse_mode: 'HTML' });
      await sendStage4Prompt(chatId, sess);
      return true;
    }

    return true;
  }

  async function handleV4Callback(query, data) {
    if (!data || !data.startsWith('d4_')) return false;
    const uid = query.from && query.from.id;
    const chatId = query.message && query.message.chat && query.message.chat.id;
    if (!uid || !chatId) return true;

    // Moderator actions: d4_mod_<action>_<uid>_<idx>
    if (data.startsWith('d4_mod_')) {
      const m = data.match(/^d4_mod_(accept|fix|reject|dump|retry)_(\d+)_(\d+)$/);
      if (!m) return true;
      const [, action, targetUidStr, idxStr] = m;
      const targetUid = Number(targetUidStr);
      const idx = Number(idxStr);
      const rel = Array.isArray(db[targetUidStr]) ? db[targetUidStr][idx] : null;
      if (!rel) {
        await tg('answerCallbackQuery', { callback_query_id: query.id, text: 'Заявка не найдена.', show_alert: true });
        return true;
      }

      if (action === 'dump') {
        const dump = [
          `📦 <b>ПОЛНЫЕ ДАННЫЕ РЕЛИЗА ${escHtml(rel.release_code || '')}</b>`,
          `Publisher: ${escHtml(rel.publisher || 'CXRNER MUSIC')}`,
          `© ${escHtml(rel.copyright_c || '—')} | ℗ ${escHtml(rel.copyright_p || '—')}`,
          `Файлов в манифесте: ${(rel.files_manifest || []).length}`,
          ...(rel.files_manifest || []).map(
            (f) => `• [${f.file_type}] ${escHtml(f.original_filename)} (${formatBytes(f.file_size)}) — ${f.moderation_delivery_status}`
          ),
        ].join('\n');
        await tg('sendMessage', moderationPayload({ text: dump.slice(0, 4000), parse_mode: 'HTML', reply_to_message_id: query.message.message_id }));
        await tg('answerCallbackQuery', { callback_query_id: query.id });
        return true;
      }

      if (action === 'retry') {
        await tg('answerCallbackQuery', { callback_query_id: query.id, text: 'Отправляю недоставленные файлы...' });
        const r = await deliverV4FilesToModeration(rel, { onlyUndelivered: true, cardMessageId: query.message.message_id });
        await tg('sendMessage', moderationPayload({
          text: `🔄 Повторная отправка завершена: доставлено ${r.delivered}, пропущено (уже в чате) ${r.skipped}, ошибок ${r.failed}.`,
          reply_to_message_id: query.message.message_id,
        }));
        return true;
      }

      if (action === 'accept') {
        rel.status = STATUS.APPROVED || STATUS.ACCEPTED;
        rel.locked = true;
        rel.moderation_history = rel.moderation_history || [];
        rel.moderation_history.push({ at: new Date().toISOString(), by_id: uid, by_name: query.from.username || query.from.first_name, action: 'accept' });
        saveDB();
        if (typeof syncModerationMirror === 'function') syncModerationMirror(targetUidStr, idx, rel);
        if (typeof saveModDb === 'function') saveModDb();
        if (typeof supabasePatchFormByRelease === 'function') {
          await supabasePatchFormByRelease(targetUidStr, rel, { status: 'approved', form_payload: rel }).catch(() => {});
        }
        const card = formatV4ModerationCard(rel, { username: (rel.tg || '').replace(/^@/, '') }, targetUid);
        await tgSafe('editMessageText', {
          chat_id: chatId,
          message_id: query.message.message_id,
          text: card,
          parse_mode: 'HTML',
          reply_markup: moderationV4Keyboard(targetUid, idx, rel),
        });
        await tgSafe('sendMessage', {
          chat_id: targetUid,
          text: `🟢 Ваша заявка <b>${escHtml(rel.release_code || '')} — ${escHtml(rel.name)}</b> принята модерацией!`,
          parse_mode: 'HTML',
        });
        await syncV4ToSupabase(targetUid, rel);
        await tgSafe('answerCallbackQuery', { callback_query_id: query.id, text: 'Заявка принята!' });
        return true;
      }

      if (action === 'fix' || action === 'reject') {
        if (!db._modPrompts) db._modPrompts = {};
        db._modPrompts[String(uid)] = {
          action: action === 'fix' ? STATUS.NEED_FIX : STATUS.REJECTED,
          idx,
          targetUid,
          cardMessageId: query.message.message_id,
          isV4: true,
        };
        saveDB();
        await tg('sendMessage', moderationPayload({
          text: `✍️ Отправьте <b>причину</b> (${action === 'fix' ? 'что исправить' : 'причина отказа'}) ответом на это сообщение для заявки <code>${escHtml(rel.release_code || '')}</code>.`,
          parse_mode: 'HTML',
          reply_to_message_id: query.message.message_id,
        }));
        await tg('answerCallbackQuery', { callback_query_id: query.id });
        return true;
      }
      return true;
    }

    // Artist fix button from notification: d4_fix_<idx>
    if (data.startsWith('d4_fix_')) {
      const idx = Number(data.slice('d4_fix_'.length));
      await tg('answerCallbackQuery', { callback_query_id: query.id });
      await startV4ReleaseFlow(chatId, uid, query.from, idx);
      return true;
    }

    const sess = getSession(uid);
    const editMsgId = (query.message && query.message.message_id) || null;
    if (data === 'd4_cancel') {
      setSession(uid, null);
      await tgSafe('answerCallbackQuery', { callback_query_id: query.id, text: 'Анкета отменена' });
      await renderWizardMsg(chatId, null, {
        text: '❌ <b>Подача релиза отменена.</b>\n\n<i>Вы всегда можете начать заново через /release.</i>',
      }, editMsgId);
      return true;
    }
    if (!sess) {
      await tgSafe('answerCallbackQuery', { callback_query_id: query.id, text: 'Сессия анкеты устарела. Запустите заново.' });
      return true;
    }

    const d = sess.draft;
    await tgSafe('answerCallbackQuery', { callback_query_id: query.id });

    if (data === 'd4_mode_tg') {
      d.transfer_method = 'telegram';
      sess.step = 's1_type';
      saveDB();
      await sendStage1Prompt(chatId, sess, editMsgId);
      return true;
    }
    if (data === 'd4_mode_cloud') {
      d.transfer_method = 'cloud';
      sess.step = 'cloud_url';
      saveDB();
      await renderWizardMsg(chatId, sess, {
        text: `${ce('cloud', '☁️')} <b>CXRNER MUSIC 4.0</b> · <i>Облачная папка</i>\n━━━━━━━━━━━━━━━━\n\nОтправьте <b>ссылку на общую папку</b> (Google Drive или Яндекс Диск):\n\n<blockquote>Убедитесь, что доступ открыт по ссылке и внутри лежат обложка 3000×3000 JPG, WAV-файлы и скриншоты DAW.</blockquote>`,
      }, editMsgId);
      return true;
    }
    if (data.startsWith('d4_type_')) {
      d.type = data.slice('d4_type_'.length);
      sess.step = 's1_name';
      saveDB();
      await sendStage1Prompt(chatId, sess, editMsgId);
      return true;
    }
    if (data === 'd4_skip_subname') {
      d.subname = '';
      sess.step = 's1_lang';
      saveDB();
      await sendStage1Prompt(chatId, sess, editMsgId);
      return true;
    }
    if (data.startsWith('d4_lang_')) {
      d.meta_lang = data.slice('d4_lang_'.length);
      sess.step = 's1_date';
      saveDB();
      await sendStage1Prompt(chatId, sess, editMsgId);
      return true;
    }
    if (data.startsWith('d4_genre_')) {
      d.genre = data.slice('d4_genre_'.length);
      d.publisher = 'CXRNER MUSIC';
      sess.step = 's1_cover';
      saveDB();
      await sendStage1Prompt(chatId, sess, editMsgId);
      return true;
    }

    // Stage 2 callbacks
    if (data === 'd4_add_track') {
      sess.step = 's2_track_title';
      saveDB();
      await sendStage2Prompt(chatId, sess, editMsgId);
      return true;
    }
    if (data === 'd4_track_same_name') {
      sess.currentTrack = {
        title: d.name,
        subname: d.subname || '',
        version: 'Original',
        genre: d.genre,
        lang: d.meta_lang,
        explicit: false,
        has_vocals: true,
        is_instrumental: false,
        artists: d.artists.map((a) => a.stage_name),
      };
      sess.step = 's2_track_version';
      saveDB();
      await sendStage2Prompt(chatId, sess, editMsgId);
      return true;
    }
    if (data.startsWith('d4_tver_')) {
      if (!sess.currentTrack) sess.currentTrack = { title: d.name };
      sess.currentTrack.version = data.slice('d4_tver_'.length);
      sess.step = 's2_track_flags';
      saveDB();
      await sendStage2Prompt(chatId, sess, editMsgId);
      return true;
    }
    if (data === 'd4_tf_explicit') {
      sess.currentTrack.explicit = !sess.currentTrack.explicit;
      saveDB();
      await sendStage2Prompt(chatId, sess, editMsgId);
      return true;
    }
    if (data === 'd4_tf_vocals') {
      sess.currentTrack.has_vocals = sess.currentTrack.has_vocals === false;
      saveDB();
      await sendStage2Prompt(chatId, sess, editMsgId);
      return true;
    }
    if (data === 'd4_tf_inst') {
      sess.currentTrack.is_instrumental = !sess.currentTrack.is_instrumental;
      saveDB();
      await sendStage2Prompt(chatId, sess, editMsgId);
      return true;
    }
    if (data === 'd4_tf_done') {
      sess.step = 's2_track_wav';
      saveDB();
      await sendStage2Prompt(chatId, sess, editMsgId, uid);
      return true;
    }

    // Stage 3 callbacks
    if (data === 'd4_to_s3') {
      sess.step = 's3_menu';
      saveDB();
      await sendStage3Prompt(chatId, uid, sess, editMsgId);
      return true;
    }
    if (data === 'd4_add_artist') {
      const dir = getDirectory(uid);
      sess.step = dir.artists.length ? 's3_pick_artist' : 's3_artist_stage';
      saveDB();
      if (sess.step === 's3_pick_artist') await sendStage3Prompt(chatId, uid, sess, editMsgId);
      else await renderWizardMsg(chatId, sess, { text: `${ce('profile', '👤')} <b>Новый исполнитель</b>\n━━━━━━━━━━━━━━━━\n\nНапиши <b>сценический псевдоним</b> артиста:` }, editMsgId);
      return true;
    }
    if (data === 'd4_new_artist') {
      sess.step = 's3_artist_stage';
      saveDB();
      await renderWizardMsg(chatId, sess, { text: `${ce('profile', '👤')} <b>Новый исполнитель</b>\n━━━━━━━━━━━━━━━━\n\nНапиши <b>сценический псевдоним</b> артиста:` }, editMsgId);
      return true;
    }
    if (data.startsWith('d4_use_artist_')) {
      const idx = Number(data.slice('d4_use_artist_'.length));
      const a = (getDirectory(uid).artists || [])[idx];
      if (a) d.artists.push({ ...a, is_primary: d.artists.length === 0 });
      sess.step = 's3_menu';
      saveDB();
      await sendStage3Prompt(chatId, uid, sess, editMsgId);
      return true;
    }
    if (data === 'd4_artist_newcard') {
      sess.tempArtist.yandex_url = 'Создать новую карточку';
      d.artists.push(sess.tempArtist);
      saveArtistToDirectory(uid, sess.tempArtist);
      sess.tempArtist = null;
      sess.step = 's3_menu';
      saveDB();
      await sendStage3Prompt(chatId, uid, sess, editMsgId);
      return true;
    }

    if (data === 'd4_contrib_same_as_artist') {
      const primary = d.artists[0];
      if (primary) {
        const contrib = {
          full_name: primary.full_name || primary.stage_name,
          roles: ['composer', 'lyricist', 'producer'],
        };
        d.contributors.push(contrib);
        saveContributorToDirectory(uid, contrib);
      }
      sess.step = 's3_menu';
      saveDB();
      await sendStage3Prompt(chatId, uid, sess, editMsgId);
      return true;
    }

    if (data === 'd4_add_contrib') {
      const dir = getDirectory(uid);
      sess.step = dir.contributors.length ? 's3_pick_contrib' : 's3_contrib_fio';
      saveDB();
      if (sess.step === 's3_pick_contrib') await sendStage3Prompt(chatId, uid, sess, editMsgId);
      else await renderWizardMsg(chatId, sess, { text: `${ce('pencil', '✍️')} <b>Новый автор</b>\n━━━━━━━━━━━━━━━━\n\nНапиши <b>ФИО автора</b>:` }, editMsgId);
      return true;
    }
    if (data === 'd4_new_contrib') {
      sess.step = 's3_contrib_fio';
      saveDB();
      await renderWizardMsg(chatId, sess, { text: `${ce('pencil', '✍️')} <b>Новый автор</b>\n━━━━━━━━━━━━━━━━\n\nНапиши <b>ФИО автора</b>:` }, editMsgId);
      return true;
    }
    if (data.startsWith('d4_use_contrib_')) {
      const idx = Number(data.slice('d4_use_contrib_'.length));
      const c = (getDirectory(uid).contributors || [])[idx];
      if (c) d.contributors.push({ ...c });
      sess.step = 's3_menu';
      saveDB();
      await sendStage3Prompt(chatId, uid, sess, editMsgId);
      return true;
    }
    if (data.startsWith('d4_crole_')) {
      const role = data.slice('d4_crole_'.length);
      if (role === 'save') {
        if (sess.tempContrib && sess.tempContrib.full_name) {
          if (!sess.tempContrib.roles.length) sess.tempContrib.roles.push('composer');
          d.contributors.push(sess.tempContrib);
          saveContributorToDirectory(uid, sess.tempContrib);
        }
        sess.tempContrib = null;
        sess.step = 's3_menu';
        saveDB();
        await sendStage3Prompt(chatId, uid, sess, editMsgId);
        return true;
      }
      if (sess.tempContrib) {
        if (sess.tempContrib.roles.includes(role)) {
          sess.tempContrib.roles = sess.tempContrib.roles.filter((r) => r !== role);
        } else {
          sess.tempContrib.roles.push(role);
        }
        saveDB();
        await renderWizardMsg(chatId, sess, {
          text: `${ce('pencil', '✍️')} <b>Роли автора: ${escHtml(sess.tempContrib.full_name)}</b>\n━━━━━━━━━━━━━━━━\n\nВыбрано: <b>${escHtml(sess.tempContrib.roles.join(', ') || 'пока нет')}</b>`,
          reply_markup: {
            inline_keyboard: [
              [
                ebtn('Композитор', sess.tempContrib.roles.includes('composer') ? 'check' : 'square', { callback_data: 'd4_crole_composer' }),
                ebtn('Автор слов', sess.tempContrib.roles.includes('lyricist') ? 'check' : 'square', { callback_data: 'd4_crole_lyricist' }),
              ],
              [
                ebtn('Продюсер', sess.tempContrib.roles.includes('producer') ? 'check' : 'square', { callback_data: 'd4_crole_producer' }),
                ebtn('Сохранить автора', 'check', { callback_data: 'd4_crole_save', style: 'success' }),
              ],
            ],
          },
        }, editMsgId);
      }
      return true;
    }

    // Stage 4 callbacks
    if (data === 'd4_to_s4') {
      sess.step = 's4_menu';
      saveDB();
      await sendStage4Prompt(chatId, sess, editMsgId);
      return true;
    }
    if (data.startsWith('d4_ai_')) {
      const key = data.slice('d4_ai_'.length);
      d.ai_usage[key] = !d.ai_usage[key];
      saveDB();
      await sendStage4Prompt(chatId, sess, editMsgId);
      return true;
    }
    if (data === 'd4_mat_proof') {
      sess.step = 's4_proof';
      saveDB();
      await renderWizardMsg(chatId, sess, {
        text: `${ce('finder', '🖥')} <b>Доказательства авторства</b>\n━━━━━━━━━━━━━━━━\n\nОтправь скриншоты проекта DAW (PNG/JPG) как <b>Документы</b> (можно несколько):`,
        reply_markup: { inline_keyboard: [[ebtn('Назад к Этапу 4', 'back', { callback_data: 'd4_to_s4' })]] },
      }, editMsgId);
      return true;
    }
    if (data === 'd4_mat_lyrics') {
      sess.step = 's4_lyrics';
      saveDB();
      await renderWizardMsg(chatId, sess, {
        text: `${ce('docLines', '📝')} <b>Текст песни</b>\n━━━━━━━━━━━━━━━━\n\nОтправь текст песни обычным сообщением:`,
        reply_markup: { inline_keyboard: [[ebtn('Назад к Этапу 4', 'back', { callback_data: 'd4_to_s4' })]] },
      }, editMsgId);
      return true;
    }
    if (data === 'd4_mat_videoshot') {
      sess.step = 's4_videoshot';
      saveDB();
      await renderWizardMsg(chatId, sess, {
        text: `${ce('video', '🎬')} <b>Видео-шот (Яндекс Музыка)</b>\n━━━━━━━━━━━━━━━━\n\nОтправь видео (MP4 H.264, 404×720, 5–20 сек, без звука) как <b>Документ</b>:`,
        reply_markup: { inline_keyboard: [[ebtn('Назад к Этапу 4', 'back', { callback_data: 'd4_to_s4' })]] },
      }, editMsgId);
      return true;
    }
    if (data === 'd4_mat_karaoke') {
      sess.step = 's4_karaoke';
      saveDB();
      await renderWizardMsg(chatId, sess, {
        text: `${ce('mic', '🎤')} <b>Караоке / TTML</b>\n━━━━━━━━━━━━━━━━\n\nОтправь караоке или TTML файл как <b>Документ</b>:`,
        reply_markup: { inline_keyboard: [[ebtn('Назад к Этапу 4', 'back', { callback_data: 'd4_to_s4' })]] },
      }, editMsgId);
      return true;
    }

    // Stage 5 callbacks
    if (data === 'd4_to_s5') {
      if (!d.rights.is_verified_account && d.transfer_method === 'telegram' && !(d.materials.proof_file_ids || []).length) {
        sess.step = 's4_proof';
        saveDB();
        await renderWizardMsg(chatId, sess, {
          text: `${ce('finder', '🖥')} <b>Нужен скриншот проекта (DAW)</b>\n━━━━━━━━━━━━━━━━\n\nДля неверифицированных аккаунтов нужен хотя бы 1 скриншот проекта (FL Studio, Ableton, Logic и др.), чтобы подтвердить авторство.\n\n<blockquote>${ce('photo', '📎')} Отправь скриншот (PNG или JPG) сюда через скрепку → <b>Файл (Документ)</b>.</blockquote>`,
          reply_markup: { inline_keyboard: [[ebtn('Назад к Этапу 4', 'back', { callback_data: 'd4_to_s4' })]] },
        }, editMsgId);
        return true;
      }
      sess.step = 's5_menu';
      saveDB();
      await sendStage5Prompt(chatId, sess, editMsgId);
      return true;
    }
    if (data === 'd4_r_confirm_go') {
      d.rights.audio_rights = true;
      d.rights.cover_rights = true;
      d.rights.authorship_confirmed = true;
      d.rights.offer_accepted = true;
      sess.step = 'preview';
      saveDB();
      await sendStage6Preview(chatId, uid, d, sess, editMsgId);
      return true;
    }
    if (data === 'd4_r_all') {
      d.rights.audio_rights = true;
      d.rights.cover_rights = true;
      d.rights.authorship_confirmed = true;
      d.rights.offer_accepted = true;
      saveDB();
      await sendStage5Prompt(chatId, sess, editMsgId);
      return true;
    }
    if (data.startsWith('d4_r_')) {
      const key = data.slice('d4_r_'.length);
      d.rights[key] = !d.rights[key];
      saveDB();
      await sendStage5Prompt(chatId, sess, editMsgId);
      return true;
    }

    // Stage 6 callbacks
    if (data === 'd4_to_s6') {
      sess.step = 'preview';
      saveDB();
      await sendStage6Preview(chatId, uid, d, sess, editMsgId);
      return true;
    }
    if (data === 'd4_edit_info') {
      sess.step = 's1_type';
      saveDB();
      await sendStage1Prompt(chatId, sess, editMsgId);
      return true;
    }
    if (data === 'd4_edit_files') {
      sess.step = d.transfer_method === 'cloud' ? 'cloud_url' : 's1_cover';
      saveDB();
      await sendStage1Prompt(chatId, sess, editMsgId);
      return true;
    }
    if (data === 'd4_submit_final') {
      const normalized = normalizeRelease4(d, db, uid, query.from);
      normalized.locked = true;
      normalized.status = STATUS.ON_UPLOAD || STATUS.PENDING;
      normalized.source = 'telegram';
      normalized.created_at = normalized.created_at || new Date().toISOString();

      setSession(uid, null);

      const out = await submitReleaseToModeration(query.from, String(uid), normalized, 'telegram', {
        existing_idx: sess.editingIdx,
      });

      await renderWizardMsg(chatId, null, {
        text: `🚀 <b>Заявка <code>${escHtml((out && out.rel && out.rel.release_code) || normalized.release_code)}</code> отправлена на модерацию!</b>\n\nВсе файлы переданы без сжатия. Вы можете отслеживать статус в разделе «Мои релизы».`,
      }, editMsgId);
      return true;
    }

    return true;
  }

  async function handleV4ModerationReply(msg) {
    if (Number((msg && msg.chat && msg.chat.id) || 0) !== Number(MOD_CHAT)) return false;
    const modUid = String((msg && msg.from && msg.from.id) || '');
    const prompt = db._modPrompts && db._modPrompts[modUid];
    if (!prompt || !prompt.isV4) return false;
    const reason = cleanStr(msg.text || '', 1500);
    if (!reason) return false;

    const targetUidStr = String(prompt.targetUid);
    const rel = Array.isArray(db[targetUidStr]) ? db[targetUidStr][prompt.idx] : null;
    delete db._modPrompts[modUid];
    if (!rel) {
      saveDB();
      return true;
    }

    rel.status = prompt.action;
    rel.moderation_history = rel.moderation_history || [];
    if (prompt.action === STATUS.NEED_FIX) {
      rel.locked = false;
      rel.fix_reason = reason;
      rel.moderation_history.push({ at: new Date().toISOString(), by_id: modUid, by_name: msg.from.username || msg.from.first_name, action: 'need_fix', reason });
    } else {
      rel.locked = true;
      rel.reject_reason = reason;
      rel.moderation_history.push({ at: new Date().toISOString(), by_id: modUid, by_name: msg.from.username || msg.from.first_name, action: 'reject', reason });
    }
    saveDB();
    if (typeof syncModerationMirror === 'function') syncModerationMirror(targetUidStr, prompt.idx, rel);
    if (typeof saveModDb === 'function') saveModDb();
    if (typeof supabasePatchFormByRelease === 'function') {
      await supabasePatchFormByRelease(targetUidStr, rel, {
        status: prompt.action === STATUS.NEED_FIX ? 'needs_fix' : 'rejected',
        reject_reason: reason,
        form_payload: rel,
      }).catch(() => {});
    }
    await syncV4ToSupabase(targetUidStr, rel);

    const card = formatV4ModerationCard(rel, { username: (rel.tg || '').replace(/^@/, '') }, targetUidStr);
    await tg('editMessageText', {
      chat_id: MOD_CHAT,
      message_id: prompt.cardMessageId,
      text: card,
      parse_mode: 'HTML',
      reply_markup: moderationV4Keyboard(targetUidStr, prompt.idx, rel),
    }).catch(() => {});

    if (prompt.action === STATUS.NEED_FIX) {
      await tg('sendMessage', {
        chat_id: targetUidStr,
        text: `🟡 <b>Требуются исправления по заявке ${escHtml(rel.release_code || '')} — ${escHtml(rel.name)}</b>\n\nПричина: ${escHtml(reason)}\n\nНажмите кнопку ниже, чтобы исправить и повторно отправить заявку:`,
        parse_mode: 'HTML',
        reply_markup: { inline_keyboard: [[{ text: `✏️ Исправить ${rel.release_code || 'заявку'}`, callback_data: `d4_fix_${prompt.idx}` }]] },
      });
    } else {
      await tg('sendMessage', {
        chat_id: targetUidStr,
        text: `🔴 <b>Заявка ${escHtml(rel.release_code || '')} — ${escHtml(rel.name)} отклонена</b>\n\nПричина: ${escHtml(reason)}`,
        parse_mode: 'HTML',
      });
    }

    await tg('sendMessage', moderationPayload({
      text: `✅ Статус заявки <code>${escHtml(rel.release_code || '')}</code> обновлён.`,
      parse_mode: 'HTML',
      reply_to_message_id: prompt.cardMessageId,
    }));
    return true;
  }

  return {
    createEmptyV4Draft,
    normalizeRelease4,
    upsertManifestItem,
    getDirectory,
    saveArtistToDirectory,
    saveContributorToDirectory,
    inspectTelegramDocument,
    formatV4ModerationCard,
    moderationV4Keyboard,
    deliverV4FilesToModeration,
    syncV4ToSupabase,
    getSession,
    setSession,
    startV4ReleaseFlow,
    handleV4Message,
    handleV4Callback,
    handleV4ModerationReply,
  };
}

module.exports = {
  createDistribution4,
  normalizeRelease4,
  upsertManifestItem,
};
