import unittest
from datetime import datetime, timedelta, timezone
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.apify_sync import (
    PLATFORM_WEIGHTS,
    WEIGHTS,
    _save_posts_and_snapshot,
    compute_social_score,
    compute_unified_ranking,
    normalize_social_target,
)
from app.contract_sync import compute_contract_score, normalize_contract_address
from app.scoring import compute_grand_leaderboard, match_participant_key
from app.database import Base
from app.models import SocialTarget


class TestSocialScoring(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite:///:memory:", connect_args={"check_same_thread": False})
        Base.metadata.create_all(bind=self.engine)
        Session = sessionmaker(bind=self.engine)
        self.db = Session()

    def tearDown(self):
        self.db.close()
        self.engine.dispose()

    def test_weights_dict_platforms(self):
        self.assertEqual(set(WEIGHTS.keys()), {"instagram", "x", "linkedin"})
        self.assertNotIn("facebook", WEIGHTS)
        self.assertEqual(PLATFORM_WEIGHTS, {"instagram": 0.4, "x": 0.3, "linkedin": 0.3})

    def test_platform_specific_scoring_and_null_skipping(self):
        # instagram: likes + comments*3 + floor(views/10)
        self.assertEqual(compute_social_score("instagram", likes=10, comments=2, views=99), 10 + 6 + 9)
        self.assertEqual(compute_social_score("instagram", likes=None, comments=2, views=None), 6)

        # x: likes + replies*3 + reposts*2 + floor(views/10)
        self.assertEqual(compute_social_score("x", likes=5, replies=2, reposts=3, views=45), 5 + 6 + 6 + 4)
        self.assertEqual(compute_social_score("x", likes=None, replies=None, reposts=4, views=None), 8)

        # linkedin: reactions + comments*3 + reposts*2
        self.assertEqual(compute_social_score("linkedin", reactions=12, comments=1, reposts=2, views=9999), 12 + 3 + 4)
        self.assertEqual(compute_social_score("linkedin", reactions=None, comments=3, reposts=None), 9)

        with self.assertRaises(ValueError):
            compute_social_score("facebook", likes=10)

        with self.assertRaises(ValueError):
            normalize_social_target("nasa", "facebook")

    def test_15_day_window_and_per_post_daily_gain(self):
        target = SocialTarget(participant_name="alice", platform="x", handle_or_url="https://x.com/alice")
        self.db.add(target)
        self.db.commit()
        self.db.refresh(target)

        day1 = datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)
        day2 = datetime(2026, 11, 21, 12, 0, tzinfo=timezone.utc)

        # Day 1: 1 recent post (score=10) + 1 expired post (>15 days old, ignored) + 1 None posted_at (ignored)
        res1 = _save_posts_and_snapshot(
            self.db,
            target,
            [
                {
                    "post_url": "https://x.com/alice/status/1",
                    "short_code": "1",
                    "likes": 10,
                    "comments": None,
                    "reposts": 0,
                    "views": None,
                    "posted_at": day1 - timedelta(days=14),  # will leave window on day2
                },
                {
                    "post_url": "https://x.com/alice/status/old",
                    "short_code": "old",
                    "likes": 999,
                    "comments": 50,
                    "reposts": 10,
                    "views": 1000,
                    "posted_at": day1 - timedelta(days=16),
                },
                {
                    "post_url": "https://x.com/alice/status/nodate",
                    "short_code": "nodate",
                    "likes": 500,
                    "posted_at": None,
                },
            ],
            now=day1,
        )
        self.assertEqual(res1["window_posts"], 1)
        self.assertEqual(res1["engagement_score"], 10)
        self.assertEqual(res1["daily_gain"], 10)  # new post = full score

        # Day 2: post/1 is now 15 days + 0s? Actually day2 - (day1 - 14d) = 15d; let's test day2 = day1 + 2 days so post/1 is 16d old (left window!)
        day3 = day1 + timedelta(days=2)
        res3 = _save_posts_and_snapshot(
            self.db,
            target,
            [
                # post/1 left the 15-day window -> ignored even if updated
                {
                    "post_url": "https://x.com/alice/status/1",
                    "short_code": "1",
                    "likes": 20,
                    "posted_at": day1 - timedelta(days=14),
                },
                # post/2 is new on day3 (score = 5 + 3*1 = 8)
                {
                    "post_url": "https://x.com/alice/status/2",
                    "short_code": "2",
                    "likes": 5,
                    "comments": 1,
                    "reposts": None,
                    "views": None,
                    "posted_at": day3 - timedelta(hours=2),
                },
            ],
            now=day3,
        )
        self.assertEqual(res3["window_posts"], 1)
        self.assertEqual(res3["engagement_score"], 8)
        self.assertEqual(res3["daily_gain"], 8)

        # Day 4: post/2 grows from 8 -> 14 (gain = 6), and post/3 appears (score = 4); post/2 cannot go negative
        day4 = day3 + timedelta(days=1)
        res4 = _save_posts_and_snapshot(
            self.db,
            target,
            [
                {
                    "post_url": "https://x.com/alice/status/2",
                    "short_code": "2",
                    "likes": 11,
                    "comments": 1,
                    "posted_at": day3 - timedelta(hours=2),
                },
                {
                    "post_url": "https://x.com/alice/status/3",
                    "short_code": "3",
                    "likes": 4,
                    "posted_at": day4 - timedelta(hours=1),
                },
            ],
            now=day4,
        )
        self.assertEqual(res4["daily_gain"], 6 + 4)

        # Day 5: post/2 drops (deleted comment: 14 -> 11) -> clamped to max(11-14, 0) = 0
        day5 = day4 + timedelta(days=1)
        res5 = _save_posts_and_snapshot(
            self.db,
            target,
            [
                {
                    "post_url": "https://x.com/alice/status/2",
                    "short_code": "2",
                    "likes": 11,
                    "comments": 0,
                    "posted_at": day3 - timedelta(hours=2),
                },
            ],
            now=day5,
        )
        self.assertEqual(res5["daily_gain"], 0)

    def test_minmax_normalization_and_weight_redistribution(self):
        entries = [
            # Instagram: min=10, max=110 -> alice=1.0, bob=0.0
            {"participant": "alice", "platform": "instagram", "window_score": 110},
            {"participant": "bob", "platform": "instagram", "window_score": 10},
            # X: min=20, max=60 -> alice=0.0, bob=1.0, carol=0.5
            {"participant": "alice", "platform": "x", "window_score": 20},
            {"participant": "bob", "platform": "x", "window_score": 60},
            {"participant": "carol", "platform": "x", "window_score": 40},
            # LinkedIn: only alice & carol -> min=50, max=150 -> alice=0.5? no, alice=1.0, carol=0.0
            {"participant": "alice", "platform": "linkedin", "window_score": 150},
            {"participant": "carol", "platform": "linkedin", "window_score": 50},
        ]
        ranked = compute_unified_ranking(entries)
        by_user = {r["participant"]: r for r in ranked}

        # alice: 0.4*1.0 + 0.3*0.0 + 0.3*1.0 = 0.7
        self.assertAlmostEqual(by_user["alice"]["final_score"], 0.7, places=4)
        # bob: has IG (0.4) + X (0.3), total weight 0.7 -> (0.4/0.7)*0.0 + (0.3/0.7)*1.0 = 3/7 = 0.4286
        self.assertAlmostEqual(by_user["bob"]["final_score"], round(0.3 / 0.7, 4), places=4)
        # carol: has X (0.3) + LI (0.3), total weight 0.6 -> (0.3/0.6)*0.5 + (0.3/0.6)*0.0 = 0.25
        self.assertAlmostEqual(by_user["carol"]["final_score"], 0.25, places=4)
        self.assertEqual([r["participant"] for r in ranked], ["alice", "bob", "carol"])

    def test_smart_contract_normalization_and_gas_scoring(self):
        self.assertEqual(
            normalize_contract_address("https://testnet.mstscan.com/address/0xAbCdEf1234567890aBcDeF1234567890AbCdEf12"),
            "0xabcdef1234567890abcdef1234567890abcdef12",
        )
        with self.assertRaises(ValueError):
            normalize_contract_address("not_an_address")

        # verified(25) + 3 callers(30) + 10 txs(20) + (250k + 150k)//100k (4) = 79
        self.assertEqual(compute_contract_score(True, 10, 3, 250_000, 150_000), 79)
        # unverified(0) + 1 caller(10) + 1 tx(2) + capped gas(500) = 512
        self.assertEqual(compute_contract_score(False, 1, 1, 90_000_000, 90_000_000), 512)

    def test_grand_leaderboard_70_25_5_weights(self):
        # alice has highest contract (100), highest social (80), lowest github (10)
        # bob has lowest contract (20), lowest social (40), highest github (50)
        rows = compute_grand_leaderboard(
            contracts_scores={"alice": 100, "bob": 20},
            social_scores={"alice": 80, "bob": 40},
            github_scores={"alice": 10, "bob": 50},
            display_names={"alice": "Alice", "bob": "Bob"},
        )
        self.assertEqual(rows[0]["participant"], "Alice")
        # Alice: 0.70*100 + 0.25*100 + 0.05*0 = 95.0
        self.assertEqual(rows[0]["final_score"], 95.0)
        # Bob: 0.70*0 + 0.25*0 + 0.05*100 = 5.0
        self.assertEqual(rows[1]["final_score"], 5.0)

    def test_name_prediction_and_deduplication(self):
        groups = {}
        k1, _ = match_participant_key("https://www.linkedin.com/in/pratham-agarkar-2885b8442", groups)
        k2, _ = match_participant_key("https://www.instagram.com/pratham.mst/#", groups)
        k3, _ = match_participant_key("prathammst-creator", groups)
        self.assertEqual(k1, k2)
        self.assertEqual(k1, k3)

        # Different surnames must NOT merge
        k4, _ = match_participant_key("Rahul Sharma", groups)
        k5, _ = match_participant_key("Rahul Verma", groups)
        self.assertNotEqual(k4, k5)

    def test_security_hardening_present(self):
        from app.config import CORS_ORIGINS
        from app.main import app, dashboard

        html = dashboard()
        self.assertIn("escHtml", html)
        self.assertIn("safeUrl", html)
        self.assertIn("browserlessLockBtn", html)
        self.assertIn("scrapeUserSelect", html)
        self.assertIn("scrapeCandidate", html)
        self.assertIn("editCandidate", html)
        self.assertIn("deleteCandidate", html)
        for field_id in ("candName", "candGithub", "candIg", "candX", "candLi", "candContract"):
            self.assertIn(field_id, html)
        self.assertLess(html.index('id="grandBody"'), html.index('id="githubSection"'))
        cors_mw = [m for m in app.user_middleware if "CORSMiddleware" in str(m.cls)]
        self.assertTrue(cors_mw)
        if "*" in CORS_ORIGINS:
            self.assertFalse(cors_mw[0].kwargs.get("allow_credentials"))

    def test_browserless_x_parser_and_snowflake(self):
        from app.apify_sync import _parse_compact_int, _parse_x_browserless_html, _snowflake_to_utc

        self.assertEqual(_parse_compact_int("1.2K"), 1200)
        self.assertEqual(_parse_compact_int("12 Likes. Like"), 12)
        self.assertIsNone(_parse_compact_int("View count"))

        dt = _snowflake_to_utc("1325473366690603008")
        self.assertIsNotNone(dt)
        self.assertEqual(dt.year, 2020)

        sample_html = """
        <ul><li>
          <div role="link" data-href="/user1/status/1325473366690603008">
            <article>
              <div lang="en">Hello <b>MST</b>!</div>
              <div data-engagement-action="reply"><button aria-label="2 Replies. Reply"></button></div>
              <div data-engagement-action="retweet"><button aria-label="3 reposts. Repost"></button></div>
              <div data-engagement-action="like"><button aria-label="15 Likes. Like"></button></div>
              <div data-engagement-action="generic"><button aria-label="1.5K Views"></button></div>
            </article>
          </div>
        </li></ul>
        """
        posts = _parse_x_browserless_html(sample_html, "https://x.com/user1", limit=10)
        self.assertEqual(len(posts), 1)
        self.assertEqual(posts[0]["post_url"], "https://x.com/user1/status/1325473366690603008")
        self.assertEqual(posts[0]["caption"], "Hello MST !")
        self.assertEqual(posts[0]["comments"], 2)
        self.assertEqual(posts[0]["reposts"], 3)
        self.assertEqual(posts[0]["likes"], 15)
        self.assertEqual(posts[0]["views"], 1500)

    def test_social_sync_cooldown_skips_recent_target(self):
        from datetime import datetime, timezone
        from types import SimpleNamespace
        from app.apify_sync import check_social_sync_cooldown

        recent_target = SimpleNamespace(
            platform="instagram",
            handle_or_url="https://www.instagram.com/demo/",
            last_synced_at=datetime.now(timezone.utc),
        )
        res = check_social_sync_cooldown(recent_target, force=False)
        self.assertIsNotNone(res)
        self.assertEqual(res["status"], "skipped")
        self.assertIn("0 credits spent", res["reason"])
        self.assertIsNone(check_social_sync_cooldown(recent_target, force=True))

    def test_apify_5_token_cycle_order(self):
        from app.apify_sync import _iter_apify_cycle

        tokens = ["t1", "t2", "t3", "t4", "t5"]
        self.assertEqual(
            _iter_apify_cycle(tokens, 0),
            [(0, "t1"), (1, "t2"), (2, "t3"), (3, "t4"), (4, "t5")],
        )
        self.assertEqual(
            _iter_apify_cycle(tokens, 3),
            [(3, "t4"), (4, "t5"), (0, "t1"), (1, "t2"), (2, "t3")],
        )


if __name__ == "__main__":
    unittest.main()
