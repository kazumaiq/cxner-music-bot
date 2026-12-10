-- =============================================================================
-- CXRNER MUSIC 4.0 — DISTRIBUTION SYSTEM UPGRADE MIGRATION (007)
-- Idempotent migration: preserves cxrner_forms & all existing tables while
-- adding normalized 4.0 distribution tables and release_4_0 fields.
-- =============================================================================

CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- 1. Extend cxrner_forms for backward-compatible unified access across Bot / Mini App / Web
ALTER TABLE IF EXISTS public.cxrner_forms
  ADD COLUMN IF NOT EXISTS release_code text,
  ADD COLUMN IF NOT EXISTS catalog_number text,
  ADD COLUMN IF NOT EXISTS transfer_method text DEFAULT 'cloud',
  ADD COLUMN IF NOT EXISTS delivery_status text DEFAULT 'pending',
  ADD COLUMN IF NOT EXISTS is_locked boolean NOT NULL DEFAULT false,
  ADD COLUMN IF NOT EXISTS metadata_language text DEFAULT 'Русский',
  ADD COLUMN IF NOT EXISTS publisher text DEFAULT 'Team i8 Music',
  ADD COLUMN IF NOT EXISTS copyright_c text,
  ADD COLUMN IF NOT EXISTS copyright_p text,
  ADD COLUMN IF NOT EXISTS ai_usage jsonb DEFAULT '{}'::jsonb,
  ADD COLUMN IF NOT EXISTS rights_info jsonb DEFAULT '{}'::jsonb,
  ADD COLUMN IF NOT EXISTS tracks jsonb DEFAULT '[]'::jsonb,
  ADD COLUMN IF NOT EXISTS contributors jsonb DEFAULT '[]'::jsonb,
  ADD COLUMN IF NOT EXISTS files_manifest jsonb DEFAULT '[]'::jsonb;

CREATE INDEX IF NOT EXISTS idx_cxrner_forms_release_code
  ON public.cxrner_forms (release_code);

-- 2. Normalized 4.0 tables
CREATE TABLE IF NOT EXISTS public.releases (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  form_id text UNIQUE,
  release_code text UNIQUE NOT NULL,
  owner_user_id text NOT NULL,
  owner_telegram_id text,
  owner_username text,
  source text NOT NULL DEFAULT 'telegram',
  title text NOT NULL,
  subname text,
  release_type text NOT NULL DEFAULT 'Single',
  metadata_language text NOT NULL DEFAULT 'Русский',
  release_date text,
  genre text,
  publisher text NOT NULL DEFAULT 'Team i8 Music',
  copyright_c text,
  copyright_p text,
  upc text,
  catalog_number text,
  transfer_method text NOT NULL DEFAULT 'telegram',
  cloud_url text,
  status text NOT NULL DEFAULT 'pending',
  delivery_status text NOT NULL DEFAULT 'pending',
  is_locked boolean NOT NULL DEFAULT false,
  moderation_chat_id text,
  moderation_message_id bigint,
  reject_reason text,
  moderator_comment text,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_releases_owner ON public.releases (owner_user_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_releases_status ON public.releases (status, created_at DESC);

CREATE TABLE IF NOT EXISTS public.release_tracks (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  release_id uuid NOT NULL REFERENCES public.releases(id) ON DELETE CASCADE,
  track_index integer NOT NULL DEFAULT 1,
  title text NOT NULL,
  subname text,
  isrc text,
  genre text,
  track_language text DEFAULT 'Русский',
  is_explicit boolean NOT NULL DEFAULT false,
  has_vocals boolean NOT NULL DEFAULT true,
  is_instrumental boolean NOT NULL DEFAULT false,
  version text DEFAULT 'Original',
  artists jsonb NOT NULL DEFAULT '[]'::jsonb,
  contributors jsonb NOT NULL DEFAULT '[]'::jsonb,
  wav_file_id text,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_release_tracks_release ON public.release_tracks (release_id, track_index);

CREATE TABLE IF NOT EXISTS public.release_artists (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  release_id uuid NOT NULL REFERENCES public.releases(id) ON DELETE CASCADE,
  track_id uuid REFERENCES public.release_tracks(id) ON DELETE CASCADE,
  stage_name text NOT NULL,
  full_name text,
  yandex_music_url text,
  create_new_card boolean NOT NULL DEFAULT false,
  is_primary boolean NOT NULL DEFAULT false,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS public.release_contributors (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  release_id uuid NOT NULL REFERENCES public.releases(id) ON DELETE CASCADE,
  track_id uuid REFERENCES public.release_tracks(id) ON DELETE CASCADE,
  full_name text NOT NULL,
  roles text[] NOT NULL DEFAULT '{}',
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS public.release_files (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  release_id uuid NOT NULL REFERENCES public.releases(id) ON DELETE CASCADE,
  track_id uuid REFERENCES public.release_tracks(id) ON DELETE SET NULL,
  track_index integer,
  file_type text NOT NULL,
  original_filename text NOT NULL,
  mime_type text,
  file_size bigint NOT NULL DEFAULT 0,
  telegram_file_id text,
  storage_path text,
  public_url text,
  upload_method text NOT NULL DEFAULT 'telegram',
  validation_status text NOT NULL DEFAULT 'valid',
  validation_meta jsonb NOT NULL DEFAULT '{}'::jsonb,
  moderation_delivery_status text NOT NULL DEFAULT 'pending',
  moderation_message_id bigint,
  delivery_error text,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_release_files_release ON public.release_files (release_id, file_type);

CREATE TABLE IF NOT EXISTS public.release_metadata (
  release_id uuid PRIMARY KEY REFERENCES public.releases(id) ON DELETE CASCADE,
  lyrics text,
  ttml_file_id text,
  karaoke_file_id text,
  videoshot_file_id text,
  social_snippet text,
  promo_text text,
  moderator_notes text,
  extra jsonb NOT NULL DEFAULT '{}'::jsonb,
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS public.release_ai_usage (
  release_id uuid PRIMARY KEY REFERENCES public.releases(id) ON DELETE CASCADE,
  ai_processing boolean NOT NULL DEFAULT false,
  ai_vocals boolean NOT NULL DEFAULT false,
  ai_beatmaking boolean NOT NULL DEFAULT false,
  ai_full_generation boolean NOT NULL DEFAULT false,
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS public.release_rights (
  release_id uuid PRIMARY KEY REFERENCES public.releases(id) ON DELETE CASCADE,
  audio_rights_confirmed boolean NOT NULL DEFAULT false,
  cover_rights_confirmed boolean NOT NULL DEFAULT false,
  authorship_confirmed boolean NOT NULL DEFAULT false,
  offer_accepted boolean NOT NULL DEFAULT false,
  is_verified_account boolean NOT NULL DEFAULT false,
  proofs_count integer NOT NULL DEFAULT 0,
  confirmed_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS public.moderation_history (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  release_id uuid NOT NULL REFERENCES public.releases(id) ON DELETE CASCADE,
  actor_id text,
  actor_username text,
  actor_name text,
  action text NOT NULL,
  status_from text,
  status_to text,
  note text,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_moderation_history_release ON public.moderation_history (release_id, created_at DESC);

-- 3. Saved Artist & Contributor Directory per user (reusable across Bot / Mini App / Web)
CREATE TABLE IF NOT EXISTS public.cxrner_contributor_directory (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  owner_user_id text NOT NULL,
  kind text NOT NULL DEFAULT 'artist', -- 'artist' | 'contributor'
  stage_name text,
  full_name text NOT NULL,
  yandex_music_url text,
  roles text[] NOT NULL DEFAULT '{}',
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_contributor_dir_owner
  ON public.cxrner_contributor_directory (owner_user_id, kind);
