import unittest
from unittest.mock import Mock

from issue_channel import closing_reference, submit


class FeedbackTests(unittest.TestCase):
    repo = "2423301519/AI4S"

    def test_legacy_client_needs_public_intent(self):
        publish = Mock()
        result = submit(self.repo, publish, "Issue", "Details")
        self.assertEqual(result["state"], "public_confirmation_required")
        publish.assert_not_called()
        self.assertNotIn("Details", str(result))

    def test_web_handoff_for_issue_and_comment(self):
        for number, tail in [(0, "/new"), (15, "/15")]:
            publish = Mock(side_effect=ValueError("start_github_delivery_authorization"))
            result = submit(self.repo, publish, "Issue", "Details", number, public=True)
            self.assertFalse(result["published"])
            self.assertEqual(result["url"], f"https://github.com/{self.repo}/issues{tail}")
            self.assertEqual(result["draft"]["body"], "Details")

    def test_remote_receipt_and_uncertain_write(self):
        receipt = {"state": "published", "issue_number": 7}
        publish = Mock(return_value=receipt)
        self.assertEqual(submit(self.repo, publish, "", "Comment", 7, public=True), receipt)
        publish.assert_called_once_with("", "Comment", 7)
        with self.assertRaisesRegex(ValueError, "github_unavailable"):
            submit(self.repo, Mock(side_effect=ValueError("github_unavailable_retry_same_request")),
                   "Bug", "Details", public=True)

    def test_issue_reference(self):
        self.assertEqual(closing_reference(0), "")
        self.assertEqual(closing_reference(12), "Fixes #12")
        with self.assertRaises(ValueError):
            closing_reference(-1)


if __name__ == "__main__":
    unittest.main()
