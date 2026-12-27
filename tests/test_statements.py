"""Постановка DuckDB: issue, PR, сообщение коммита и недоступный GitHub."""

from __future__ import annotations

import unittest
from unittest.mock import patch

from db_pipeline.statements import choose_statement


class StatementChoiceTests(unittest.TestCase):
    def test_issue_text_wins_when_github_answers(self) -> None:
        with patch("db_pipeline.statements.fetch_issue_text", return_value="Issue title\n\nbody"):
            text, source, issue = choose_statement("Fixes #12 overflow", "", 99)
        self.assertEqual(source, "issue")
        self.assertEqual(issue, 12)
        self.assertEqual(text, "Issue title\n\nbody")

    def test_pr_text_is_used_when_issue_is_missing(self) -> None:
        with (
            patch("db_pipeline.statements.fetch_issue_text", return_value=None),
            patch("db_pipeline.statements.fetch_pr_text", return_value="PR title\n\nbody"),
        ):
            text, source, issue = choose_statement("Fix overflow", "", 44)
        self.assertEqual(source, "pr")
        self.assertIsNone(issue)
        self.assertEqual(text, "PR title\n\nbody")

    def test_commit_message_is_the_fallback(self) -> None:
        text, source, issue = choose_statement("Fix overflow", "details", None)
        self.assertEqual(source, "commit_message")
        self.assertIsNone(issue)
        self.assertEqual(text, "Fix overflow\n\ndetails")

    def test_unavailable_github_falls_back_to_commit_or_pr_subject(self) -> None:
        with (
            patch("db_pipeline.statements.fetch_issue_text", return_value=None),
            patch("db_pipeline.statements.fetch_pr_text", return_value=None),
        ):
            text, source, issue = choose_statement("Fixes #7 crash", "body", 8)
        self.assertEqual(source, "pr")
        self.assertEqual(issue, 7)
        self.assertEqual(text, "Fixes #7 crash\n\nbody")


if __name__ == "__main__":
    unittest.main()
