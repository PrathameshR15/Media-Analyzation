import re
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

SECRET_PATTERNS = [
    re.compile(r"apify_api_[A-Za-z0-9]{10,}"),
    re.compile(r"ghp_[A-Za-z0-9]{20,}"),
    re.compile(r"github_pat_[A-Za-z0-9_]{20,}"),
    re.compile(r"gho_[A-Za-z0-9]{20,}"),
    re.compile(r"AKIA[0-9A-Z]{16}"),
    re.compile(r"BEGIN (?:RSA |EC |OPENSSH |PGP )?PRIVATE KEY"),
    re.compile(r"mongodb(?:\+srv)?://[^/\s]+:[^@\s]+@"),
]

EXCLUDED_FILES = {
    ".githooks/pre-commit",
    "tests/test_no_secrets.py",
}


class TestNoSecrets(unittest.TestCase):
    def test_tracked_files_contain_no_secrets(self):
        out = subprocess.check_output(["git", "ls-files"], cwd=ROOT, text=True)
        for rel in out.splitlines():
            rel = rel.strip()
            if not rel or rel in EXCLUDED_FILES:
                continue
            path = ROOT / rel
            if not path.is_file():
                continue
            content = path.read_text(encoding="utf-8", errors="ignore")
            for pat in SECRET_PATTERNS:
                self.assertIsNone(
                    pat.search(content),
                    f"Potential secret matching {pat.pattern} found in {rel}",
                )

    def test_env_example_has_no_secret_values(self):
        env_example = (ROOT / ".env.example").read_text(encoding="utf-8")
        for key in (
            "GITHUB_TOKEN",
            "APIFY_TOKEN",
            "APIFY_TOKEN_1",
            "APIFY_TOKEN_2",
            "APIFY_TOKEN_3",
            "APIFY_TOKEN_4",
            "APIFY_TOKEN_5",
            "APIFY_TOKENS",
            "API_SECRET",
            "MONGO_URL",
            "BROWSERLESS_TOKEN",
            "BROWSERLESS_TOKEN_2",
        ):
            match = re.search(rf"^{key}=(.*)$", env_example, flags=re.MULTILINE)
            self.assertIsNotNone(match, f"{key} missing from .env.example")
            self.assertEqual(
                match.group(1).strip(),
                "",
                f"{key} in .env.example must be empty",
            )

    def test_env_is_gitignored(self):
        res = subprocess.run(
            ["git", "check-ignore", "-q", ".env"],
            cwd=ROOT,
        )
        self.assertEqual(res.returncode, 0, ".env must be ignored by .gitignore")


if __name__ == "__main__":
    unittest.main()
