"""Run from this folder: python3 -m unittest test_check_terms"""
import contextlib
import io
import tempfile
import unittest
from pathlib import Path

import check_terms as ct

TERMS = """
| Term | In one line | Avoid | Note |
|---|---|---|---|
| **Order** | One purchase | report, post (for a Order) | x |
| **Parcel** | One box that we send | incident (for a Parcel, always), cluster | x |
| **Refund** | Money that we return | — | x |

| Write | For | Do not write |
|---|---|---|
| **Team** | A work area | squad |
"""


class ParseTerms(unittest.TestCase):
    def test_reads_only_the_avoid_column(self):
        self.assertEqual(ct.parse_terms(TERMS), [
            ("report", "Order", ""),
            ("post", "Order", "for a Order"),
            ("incident", "Parcel", "for a Parcel, always"),
            ("cluster", "Parcel", ""),
        ])


class Check(unittest.TestCase):
    def words(self, text):
        return {k[0]: v for k, v in ct.check(text, ct.parse_terms(TERMS))[0].items()}

    def test_finds_plurals_and_any_case_with_line_numbers(self):
        self.assertEqual(self.words("One.\n\nIncidents and\na Cluster."), {"incident": [3], "cluster": [3]})

    def test_whole_words_only(self):
        self.assertEqual(self.words("The reporter wrote a postmortem about clustering and post-deploy."), {})

    def test_skips_code_urls_and_comments(self):
        text = "`incident`\n\n```\ncluster\n```\n\n<!-- post -->\n\n[here](https://x.io/report) https://x.io/post."
        self.assertEqual(self.words(text), {})

    def test_an_inner_fence_does_not_end_a_longer_one(self):
        self.assertEqual(self.words("````\n```\ncluster\n```\ncluster\n````\n"), {})

    def test_reads_table_cells_and_link_text(self):
        self.assertEqual(self.words("| a | b |\n|---|---|\n| x | [cluster](https://x.io) |"), {"cluster": [3]})

    def long(self, text):
        return [(n, c) for n, c, _ in ct.check(text, [])[1]]

    def test_25_words_pass_and_26_do_not(self):
        self.assertEqual(self.long(" ".join(["word"] * 25) + "."), [])
        self.assertEqual(self.long(" ".join(["word"] * 26) + "."), [(1, 26)])

    def test_list_items_and_cells_are_separate_sentences(self):
        item = " ".join(["word"] * 15)
        self.assertEqual(self.long(f"- {item}\n- {item}\n\n| {item} | {item} |"), [])

    def test_a_sentence_can_wrap_over_lines(self):
        self.assertEqual(self.long("\n".join([" ".join(["word"] * 10)] * 3)), [(1, 30)])

    def test_abbreviations_do_not_end_a_sentence(self):
        self.assertEqual(self.long("word " * 15 + "e.g. " + "word " * 15), [(1, 31)])


class Main(unittest.TestCase):
    def run_main(self, pointer, draft="A cluster."):
        with tempfile.TemporaryDirectory() as repo:
            root = Path(repo)
            (root / "docs/agents").mkdir(parents=True)
            (root / "docs/agents/domain.md").write_text(pointer)
            (root / "terms.md").write_text(TERMS)
            (root / "draft.md").write_text(draft)
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                code = ct.main([str(root / "draft.md"), "--repo", repo])
            return code, out.getvalue() + err.getvalue()

    def test_follows_the_pointer(self):
        code, out = self.run_main("- **Terms file**: `terms.md` (master copy)")
        self.assertEqual(code, 1)
        self.assertIn('"cluster" -> use "Parcel"', out)

    def test_clean_draft(self):
        self.assertEqual(self.run_main("- **Terms file**: `terms.md`", "A Parcel.")[0], 0)

    def test_says_so_when_there_is_no_terms_file(self):
        code, out = self.run_main("# Domain")
        self.assertEqual(code, 0)
        self.assertIn("only sentence length", out)

    def test_a_fenced_pointer_is_only_an_example(self):
        example = "```\n- **Terms file**: `<owner>/<repo>:terms/<team>.md`\n```\n"
        code, out = self.run_main(example, "word " * 30)
        self.assertEqual(code, 1)
        self.assertIn("30 words", out)
        self.assertIn("gone.md", self.run_main(example + "- **Terms file**: `gone.md`")[1])

    def test_a_missing_terms_file_is_an_error_not_a_pass(self):
        self.assertEqual(self.run_main("- **Terms file**: `gone.md`")[0], 2)


if __name__ == "__main__":
    unittest.main()
