"""Unit tests for Module 3 (Stream Processor): validation, deduplication, KOL scoring, and keywords."""

from __future__ import annotations

import unittest

from processor.config import ScoringWeights, parse_config
from processor.state import EventValidationError, StreamState, validate_event
from processor.tokenizer import extract_keywords_and_hashtags


def sample_event(
    event_id: str = "evt-1",
    platform: str = "youtube",
    event_type: str = "comment",
    kol_id: str = "youtube:kol-101",
    likes: int = 10,
    comments: int = 2,
    shares: int = 1,
    views: int = 100,
    hashtags: list[str] | None = None,
    text: str = "Review sản phẩm kem dưỡng rất tốt #Skincare #Beauty2026",
    lang: str | None = "vi",
) -> dict:
    return {
        "event_id": event_id,
        "platform": platform,
        "event_type": event_type,
        "content_id": "content-123",
        "parent_id": "parent-123",
        "kol_id": kol_id,
        "author": {
            "id": "youtube:user-1",
            "handle": "@kol_reviewer",
            "followers": 50000,
        },
        "text": text,
        "hashtags": hashtags if hashtags is not None else ["skincare"],
        "mentions": ["@brand"],
        "metrics": {
            "likes": likes,
            "shares": shares,
            "comments": comments,
            "views": views,
        },
        "lang": lang,
        "created_at": "2026-11-12T10:00:00.000Z",
        "ingested_at": "2026-11-12T10:00:01.000Z",
        "source": {"collector": "unit-test", "version": "1.0"},
    }


class TestStreamProcessor(unittest.TestCase):
    def test_parse_config_defaults_and_custom_args(self) -> None:
        cfg = parse_config(["--bootstrap", "kafka:9092", "--dedup-size", "5000"])
        self.assertEqual(cfg.bootstrap_servers, "kafka:9092")
        self.assertEqual(cfg.dedup_cache_size, 5000)
        self.assertEqual(cfg.input_topics, ["kol.raw.bluesky", "kol.raw.youtube"])

    def test_validate_event_success_and_failures(self) -> None:
        ev = sample_event()
        self.assertEqual(validate_event(ev)["kol_id"], "youtube:kol-101")

        with self.assertRaises(EventValidationError):
            validate_event("not-a-dict")

        bad_missing = sample_event()
        del bad_missing["kol_id"]
        with self.assertRaises(EventValidationError):
            validate_event(bad_missing)

        bad_platform = sample_event(platform="tiktok")
        with self.assertRaises(EventValidationError):
            validate_event(bad_platform)

    def test_tokenizer_extracts_hashtags_and_filters_stopwords(self) -> None:
        ev = sample_event(
            hashtags=["#Review", "Skincare"],
            text="Sản phẩm này của mình rất tốt cho làn da #Beauty2026 https://example.com @user1",
        )
        pairs = dict(extract_keywords_and_hashtags(ev, extract_from_text=True))
        # Explicit and inline hashtags must be normalized and marked True
        self.assertTrue(pairs.get("review"))
        self.assertTrue(pairs.get("skincare"))
        self.assertTrue(pairs.get("beauty2026"))
        # Stopwords ("của", "mình", "rất", "cho", "này") and URLs/mentions must be excluded
        self.assertNotIn("của", pairs)
        self.assertNotIn("mình", pairs)
        self.assertNotIn("http", pairs)
        self.assertNotIn("user1", pairs)
        # Vietnamese is counted as two-syllable phrases, never as lone syllables
        self.assertIn("sản phẩm", pairs)
        self.assertIn("làn da", pairs)
        self.assertFalse(pairs["sản phẩm"])
        self.assertNotIn("sản", pairs)
        self.assertNotIn("rất tốt", pairs)  # "rất" is a stopword

    def test_portuguese_is_not_mistaken_for_vietnamese(self) -> None:
        # "ã" also exists in Portuguese: "eu não", "são os" were counted as Vietnamese phrases.
        for lang in ("pt", None):
            ev = sample_event(text="Eu não sei por que são os melhores jogadores da liga", lang=lang)
            pairs = dict(extract_keywords_and_hashtags(ev))
            self.assertNotIn("eu não", pairs)
            self.assertNotIn("são os", pairs)
            self.assertNotIn("não", pairs)  # Portuguese stopword
            self.assertIn("jogadores", pairs)
        # Romanian "ă" is not Vietnamese either.
        pairs = dict(extract_keywords_and_hashtags(
            sample_event(text="Now playing: Fanfare Ciocărlia - Asfalt Tango", lang="en")))
        self.assertIn("ciocărlia", pairs)
        self.assertNotIn("fanfare ciocărlia", pairs)
        # Vietnamese without a lang tag (or with the app's "en") is still recognised.
        ev = sample_event(text="Đánh giá chi tiết sản phẩm mới", lang="en")
        pairs = dict(extract_keywords_and_hashtags(ev))
        self.assertIn("sản phẩm", pairs)
        self.assertIn("chi tiết", pairs)

    def test_function_words_of_common_languages_are_not_keywords(self) -> None:
        cases = {
            "en": ("Why did him and those people get too little right because of Coventry", "coventry"),
            "de": ("Ich habe das mit der Bundesliga auf den Punkt gebracht", "bundesliga"),
            "es": ("Que partido para los aficionados del Barcelona", "barcelona"),
        }
        for lang, (text, keyword) in cases.items():
            pairs = dict(extract_keywords_and_hashtags(sample_event(text=text, lang=lang)))
            self.assertIn(keyword, pairs, lang)
            for noise in ("why", "him", "those", "too", "little", "right", "because",
                          "ich", "das", "mit", "der", "auf", "den", "que", "para", "los", "del"):
                self.assertNotIn(noise, pairs, f"{lang}: {noise}")
        # "die" is a German article but an English word: only German texts drop it.
        self.assertNotIn("die", dict(extract_keywords_and_hashtags(
            sample_event(text="Die Mannschaft spielt heute", lang="de"))))
        self.assertIn("die", dict(extract_keywords_and_hashtags(
            sample_event(text="Plants die without water", lang="en"))))
        # Pieces of bare links are not topics.
        pairs = dict(extract_keywords_and_hashtags(
            sample_event(text="watch youtu.be/abc and bsky.app/profile/someone", lang="en")))
        for noise in ("youtu", "bsky", "app", "profile"):
            self.assertNotIn(noise, pairs)

    def test_deduplication_skips_duplicate_event_ids(self) -> None:
        state = StreamState(window_minutes=15, dedup_cache_size=100)
        ev = sample_event(event_id="dup-1", likes=10, comments=0, shares=0, views=0)

        self.assertTrue(state.process_event(ev, now_ts=1000.0))
        self.assertFalse(state.process_event(ev, now_ts=1001.0))
        self.assertEqual(state.kols["youtube:kol-101"].total_events, 1)
        self.assertEqual(state.kols["youtube:kol-101"].total_likes, 10)

    def test_kol_scoring_and_sliding_window_eviction(self) -> None:
        weights = ScoringWeights(
            comment_event=2.0,
            like_metric=1.0,
            comment_metric=3.0,
            share_metric=5.0,
            view_metric=0.01,
        )
        state = StreamState(window_minutes=10, weights=weights)

        # Event 1 at t = 100s: base(2) + 10*1 + 2*3 + 1*5 + 100*0.01 = 2 + 10 + 6 + 5 + 1 = 24.0
        ev1 = sample_event(event_id="e1", likes=10, comments=2, shares=1, views=100)
        state.process_event(ev1, now_ts=100.0)

        # Event 2 at t = 500s: same score = 24.0
        ev2 = sample_event(event_id="e2", likes=10, comments=2, shares=1, views=100)
        state.process_event(ev2, now_ts=500.0)

        kol_outs, kw_outs = state.collect_dirty_outputs(now_ts=500.0)
        self.assertEqual(len(kol_outs), 1)
        _, kol_payload = kol_outs[0]
        self.assertEqual(kol_payload["total_events"], 2)
        self.assertEqual(kol_payload["window_events"], 2)
        self.assertAlmostEqual(kol_payload["engagement_score"], 48.0)
        self.assertAlmostEqual(kol_payload["window_score"], 48.0)
        self.assertTrue(len(kw_outs) > 0)

        # Advance time to t = 750s (window is 600s -> cutoff = 150s, so ev1 at t=100s expires)
        kol_outs_after, _ = state.collect_dirty_outputs(now_ts=750.0)
        self.assertEqual(len(kol_outs_after), 1)
        _, after_payload = kol_outs_after[0]
        # Cumulative score stays 48.0, but window score drops to 24.0
        self.assertEqual(after_payload["total_events"], 2)
        self.assertEqual(after_payload["window_events"], 1)
        self.assertAlmostEqual(after_payload["engagement_score"], 48.0)
        self.assertAlmostEqual(after_payload["window_score"], 24.0)
        self.assertEqual(after_payload["metrics_window"]["likes"], 10)
        self.assertEqual(after_payload["metrics_total"]["likes"], 20)

    def test_english_text_keeps_single_words(self) -> None:
        ev = sample_event(hashtags=[], text="Amazing camera review of the new phone")
        ev["lang"] = "en"
        pairs = dict(extract_keywords_and_hashtags(ev))
        self.assertIn("amazing", pairs)
        self.assertIn("camera", pairs)
        self.assertNotIn("the", pairs)

    def test_handle_comes_only_from_the_kols_own_events(self) -> None:
        state = StreamState()
        fan_comment = sample_event(event_id="c1", kol_id="youtube:UCkol")  # author is youtube:user-1
        state.process_event(fan_comment, now_ts=1000.0)
        self.assertIsNone(state.kols["youtube:UCkol"].handle)

        own_post = sample_event(event_id="p1", event_type="post", kol_id="youtube:UCkol")
        own_post["author"] = {"id": "youtube:UCkol", "handle": "@RealKol", "followers": 900000}
        state.process_event(own_post, now_ts=1001.0)
        self.assertEqual(state.kols["youtube:UCkol"].handle, "@RealKol")
        self.assertEqual(state.kols["youtube:UCkol"].followers, 900000)

        # Bluesky author ids have no platform prefix
        bsky = sample_event(event_id="b1", platform="bluesky", event_type="post", kol_id="bluesky:did:plc:x")
        bsky["author"] = {"id": "did:plc:x", "handle": "x.bsky.social"}
        state.process_event(bsky, now_ts=1002.0)
        self.assertEqual(state.kols["bluesky:did:plc:x"].handle, "x.bsky.social")

    def test_replayed_old_events_count_in_totals_but_not_in_window(self) -> None:
        state = StreamState(window_minutes=15)
        now_ts = 1_800_000_000.0
        old = sample_event(event_id="old", likes=10, comments=0, shares=0, views=0)
        old["ingested_at"] = "2020-01-01T00:00:00Z"
        state.process_event(old, now_ts=now_ts)
        (_, payload), = state.collect_dirty_outputs(now_ts=now_ts)[0]
        self.assertEqual(payload["total_events"], 1)
        self.assertEqual(payload["window_events"], 0)
        self.assertAlmostEqual(payload["window_score"], 0.0)
        self.assertGreater(payload["engagement_score"], 0)

    def test_eviction_and_restore_keep_cumulative_totals(self) -> None:
        state = StreamState(max_active_kols=2)
        for i in range(3):
            state.process_event(sample_event(event_id=f"e{i}", kol_id=f"youtube:k{i}"), now_ts=1000.0 + i)
        kol_outputs, _ = state.collect_dirty_outputs(now_ts=1010.0)
        saved = {kol_id: payload for kol_id, payload in kol_outputs}
        self.assertEqual(state.evict_inactive(), 1)
        self.assertNotIn("youtube:k0", state.kols)  # least recently active goes first

        self.assertTrue(state.seed_kol("youtube:k0", saved["youtube:k0"]))
        state.process_event(sample_event(event_id="e-again", kol_id="youtube:k0"), now_ts=1020.0)
        record = state.kols["youtube:k0"]
        self.assertEqual(record.total_events, 2)
        self.assertAlmostEqual(record.total_score, 2 * saved["youtube:k0"]["engagement_score"])

    def test_keywords_are_partial_counts_per_source_partition(self) -> None:
        state = StreamState()
        state.process_event(sample_event(event_id="a", kol_id="youtube:k1", hashtags=["solo"], text="x"),
                            1000.0, source="kol.raw.youtube:0")
        state.process_event(sample_event(event_id="b", kol_id="youtube:k2", hashtags=["solo"], text="x"),
                            1000.0, source="kol.raw.youtube:1")
        _, keywords = state.collect_dirty_outputs(now_ts=1001.0)
        partials = {p["source_partition"]: p for kw, p in keywords if kw == "solo"}
        self.assertEqual(set(partials), {"kol.raw.youtube:0", "kol.raw.youtube:1"})
        self.assertEqual([p["count"] for p in partials.values()], [1, 1])
        self.assertEqual([p["unique_kols"] for p in partials.values()], [1, 1])

    def test_decayed_keyword_is_published_down_to_zero(self) -> None:
        """A keyword already in PostgreSQL must reach 0 there, even when others crowd the top list."""
        state = StreamState(window_minutes=1)
        state.process_event(sample_event(event_id="old", hashtags=["old"], text="x"), 1000.0)
        state.collect_dirty_outputs(now_ts=1000.0, top_keywords_limit=1)

        later = 1000.0 + 120
        for n in range(5):
            ev = sample_event(event_id=f"n{n}", kol_id=f"youtube:x{n}", hashtags=[f"new{n}"], text="x")
            ev["ingested_at"] = ev["created_at"] = "2026-11-12T10:00:00Z"
            state.process_event(ev, later)  # ingested_at clamps to now: inside the window
        _, keywords = state.collect_dirty_outputs(now_ts=later, top_keywords_limit=1)
        published = dict(keywords)
        self.assertIn("old", published)
        self.assertEqual(published["old"]["count"], 0)
        self.assertEqual(len(keywords), 2)  # "old" going to 0 + one new keyword (the limit)

        state.collect_dirty_outputs(now_ts=later + 1, top_keywords_limit=1)
        self.assertNotIn("old", state.keywords.get("", {}))

    def test_likes_and_reposts_do_not_count_keywords_of_the_target_post(self) -> None:
        state = StreamState()
        for i, event_type in enumerate(("like", "repost", "follow")):
            state.process_event(sample_event(event_id=f"i{i}", event_type=event_type, hashtags=["viral"],
                                             text="bài viết viral #viral"), 1000.0)
        _, keywords = state.collect_dirty_outputs(now_ts=1001.0)
        self.assertEqual(keywords, [])
        self.assertEqual(state.kols["youtube:kol-101"].total_events, 3)  # still scored for the KOL

    def test_url_anchor_is_not_a_hashtag(self) -> None:
        pairs = dict(extract_keywords_and_hashtags({"text": "xem https://example.com/page#anchor #thật"}))
        self.assertNotIn("anchor", pairs)
        self.assertTrue(pairs.get("thật"))

    def test_revoked_partition_is_forgotten_and_its_keywords_zeroed(self) -> None:
        state = StreamState()
        src = "kol.raw.youtube:2"
        state.process_event(sample_event(event_id="a", kol_id="youtube:k1", hashtags=["moved"]), 1000.0, source=src)
        state.process_event(sample_event(event_id="b", kol_id="youtube:k9", hashtags=["stay"]), 1000.0,
                            source="kol.raw.youtube:0")
        state.collect_dirty_outputs(now_ts=1001.0)

        zeroed = dict(state.drop_sources({src}))
        self.assertNotIn("youtube:k1", state.kols)
        self.assertIn("youtube:k9", state.kols)
        self.assertEqual(zeroed["moved"]["count"], 0)
        self.assertEqual(zeroed["moved"]["unique_kols"], 0)
        self.assertEqual(zeroed["moved"]["source_partition"], src)
        self.assertNotIn("stay", zeroed)
        self.assertNotIn(src, state.keywords)

        # When the partition comes back, the KOL is restored from PostgreSQL, not from stale RAM.
        self.assertTrue(state.seed_kol("youtube:k1", {"platform": "youtube", "total_events": 7}))

    def test_snapshot_metrics_add_only_their_growth(self) -> None:
        """A video re-read with the same event_id adds what grew, not the whole snapshot again."""
        state = StreamState(weights=ScoringWeights(post_event=5.0, like_metric=1.0, view_metric=0.01))
        video = sample_event(event_id="v1", event_type="post", likes=100, comments=0, shares=0, views=1000)
        self.assertTrue(state.process_event(video, 1000.0))
        record = state.kols["youtube:kol-101"]
        self.assertEqual(record.total_likes, 100)
        self.assertAlmostEqual(record.total_score, 5 + 100 + 10)

        self.assertFalse(state.process_event(dict(video), 1001.0))  # same counts: nothing new
        grown = sample_event(event_id="v1", event_type="post", likes=150, comments=0, shares=0, views=3000)
        self.assertTrue(state.process_event(grown, 1002.0))
        self.assertEqual(record.total_likes, 150)
        self.assertEqual(record.total_views, 3000)
        self.assertEqual(record.total_events, 1)  # still one video
        self.assertAlmostEqual(record.total_score, 5 + 150 + 30)

        # An unlike lowers the count; winning the like back must not be counted twice.
        state.process_event(sample_event(event_id="v1", event_type="post", likes=140, comments=0,
                                         shares=0, views=3000), 1003.0)
        state.process_event(sample_event(event_id="v1", event_type="post", likes=150, comments=0,
                                         shares=0, views=3000), 1004.0)
        self.assertEqual(record.total_likes, 150)

    def test_snapshots_survive_a_restart_through_the_saved_payload(self) -> None:
        state = StreamState()
        state.process_event(sample_event(event_id="v1", likes=100, comments=0, shares=0, views=0), 1000.0)
        (_, saved), = state.collect_dirty_outputs(now_ts=1001.0)[0]
        self.assertEqual(saved["content_snapshots"]["v1"]["likes"], 100)

        restarted = StreamState()  # dedup cache is empty, like after a crash
        restarted.seed_kol("youtube:kol-101", saved)
        resent = sample_event(event_id="v1", likes=100, comments=0, shares=0, views=0)
        self.assertFalse(restarted.process_event(resent, 2000.0))
        self.assertEqual(restarted.kols["youtube:kol-101"].total_likes, 100)
        grown = sample_event(event_id="v1", likes=120, comments=0, shares=0, views=0)
        self.assertTrue(restarted.process_event(grown, 2001.0))
        self.assertEqual(restarted.kols["youtube:kol-101"].total_likes, 120)

    def test_eviction_prefers_empty_windows_and_waits_for_the_writer(self) -> None:
        state = StreamState(window_minutes=1, max_active_kols=1, evict_min_age_seconds=60)
        old = sample_event(event_id="o", kol_id="youtube:old")
        old["ingested_at"] = "2020-01-01T00:00:00Z"  # outside the window: empty window
        state.process_event(old, 1000.0)
        state.process_event(sample_event(event_id="n", kol_id="youtube:live"), 1000.0)  # live window
        state.collect_dirty_outputs(now_ts=1000.0)

        self.assertEqual(state.evict_inactive(now_ts=1030.0), 0)  # published 30 s ago: too recent
        self.assertEqual(state.evict_inactive(now_ts=1100.0), 1)
        self.assertNotIn("youtube:old", state.kols)
        self.assertIn("youtube:live", state.kols)

    def test_keyword_limit_drops_unpublished_keywords_first(self) -> None:
        state = StreamState(max_active_keywords=2)
        state.process_event(sample_event(event_id="a", hashtags=["kept"], text="x"), 1000.0)
        state.collect_dirty_outputs(now_ts=1000.0)  # "kept" is published
        for i in range(3):
            state.process_event(sample_event(event_id=f"b{i}", hashtags=[f"tag{i}"], text="x"), 1001.0)
        self.assertEqual(state.trim_keywords(), 2)
        self.assertEqual(state.keyword_count(), 2)
        self.assertIn("kept", state.keywords[""])

    def test_last_event_at_never_moves_backwards(self) -> None:
        state = StreamState()
        new = sample_event(event_id="new")
        new["created_at"] = "2026-11-12T12:00:00Z"
        old = sample_event(event_id="old")
        old["created_at"] = "2026-11-12T09:00:00Z"
        state.process_event(new, 1000.0)
        state.process_event(old, 1001.0)
        self.assertEqual(state.kols["youtube:kol-101"].last_event_at, "2026-11-12T12:00:00Z")


if __name__ == "__main__":
    unittest.main()
