"""Regression tests for the generated reference and the published project paths."""

from collections import defaultdict
from html.parser import HTMLParser
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from urllib.parse import unquote, urljoin, urlsplit

from mkdocs.exceptions import PluginError
import polib

from sdk import ROOT, entries, translations, update_catalog
from site_hooks import DEMO, demo_excerpt

SITE = "https://paticcaa.github.io/pain/"
REPO = "https://github.com/paticcaa/pain/blob/main/"
OUTPUT = ROOT / "output/docs"


class Reference(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.headers = Path(directory.name)

    def extract(self, members):
        header = "namespace pain {\n/// A test type.\nstruct Sample {\n" + members + "\n};\n}"
        (self.headers / "sample.h").write_text(header)
        return entries(self.headers)

    def test_extract_each_overload_verbatim(self):
        api = self.extract("""
/// @param id The identifier.
/// @return A matching item.
static const Item* find(int id);
/// @param key The key.
/// @return A matching item.
Item& find(const Key& key) const;
/// Number of entries.
int count = 0;
/// @internal
void reserved();
Sample(const Sample&) = delete;
private:
int state;
""")
        self.assertEqual([e.name for e in api], ["Sample", "Sample::find", "Sample::find", "Sample::count"])
        self.assertEqual(api[1].signature, "static const Item* find(int id);")
        self.assertEqual(api[2].signature, "Item& find(const Key& key) const;")
        self.assertEqual(api[2].comments["key"], "The key.")

    def test_document_scoped_enum_with_terminator(self):
        declaration = "enum class Mode { kRead, kCreate };"
        (self.headers / "mode.h").write_text(f"namespace pain {{\n/// How to open.\n{declaration}\n}}")
        mode, = entries(self.headers)
        self.assertEqual(mode.name, "Mode")
        self.assertEqual(mode.signature, declaration)

    def test_reject_missing_or_stale_comments(self):
        for member in [
            "void added();",
            "int added;",
            "///\nint empty;",
            "/// @param old Old name.\nvoid f(int renamed);",
            "/// @param extra Removed parameter.\nvoid f();",
            "/// @param x A.\n/// @param x B.\nvoid f(int x);",
            "/// Get the result.\nint f();",
            "/// @return Value.\nvoid f();",
            "/// Not a declaration.\nint f(;",
        ]:
            with self.subTest(member=member), self.assertRaises(PluginError):
                self.extract(member)

    def test_base_id_headers_are_checked_like_handle_headers(self):
        base = self.headers / "base"
        base.mkdir()
        header = base / "sample_id.h"
        header.write_text("""namespace pain {
/// Binary format version.
inline constexpr unsigned VERSION = 1;
/// A fixed-size ID.
class SampleID {
public:
    /// @param text Encoded ID.
    /// @return Decoded ID.
    static SampleID parse(const char* text);
};
static_assert(sizeof(SampleID) == 1);
}""")
        api = entries(self.headers)
        self.assertEqual([e.name for e in api], ["VERSION", "SampleID", "SampleID::parse"])
        self.assertEqual(api[0].signature, "inline constexpr unsigned VERSION = 1;")
        self.assertEqual(api[2].comments["text"], "Encoded ID.")
        header.write_text(header.read_text().replace("@param text", "@param stale"))
        with self.assertRaises(PluginError):
            entries(self.headers)

    def test_require_current_translations(self):
        path = self.headers / "test.po"
        api = self.extract("/// Use `x`.\nvoid call();")
        update_catalog(api, path)
        with self.assertRaises(PluginError):
            translations(api, path)
        catalog = polib.pofile(path)
        catalog[0].msgstr = "测试类型。"
        catalog[1].msgstr = "使用 `y`。"
        catalog.save()
        with self.assertRaises(PluginError):
            translations(api, path)
        catalog[1].msgstr = "使用 `x`。"
        catalog.save()
        self.assertEqual(translations(api, path)["Use `x`."], "使用 `x`。")
        changed = self.extract("/// Use `x` twice.\nvoid call();")
        with self.assertRaises(PluginError):
            translations(changed, path)
        update_catalog(changed, path)
        self.assertEqual([entry.msgstr for entry in polib.pofile(path)], ["测试类型。", ""])


class Page(HTMLParser):
    def __init__(self, path):
        super().__init__()
        self.ids = set()
        self.links = []
        self.code = defaultdict(list)
        self.language = None
        self.feed(path.read_text())
        self.close()

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if "id" in attrs:
            self.ids.add(attrs["id"])
        for key in ("href", "src"):
            if key in attrs:
                self.links.append(attrs[key])
        if tag == "path" and not attrs.get("d"):
            raise AssertionError("Missing Rinne icon")
        if tag == "code" and attrs.get("class", "").startswith("language-"):
            self.language = attrs["class"].removeprefix("language-")
            self.code[self.language].append("")

    def handle_data(self, data):
        if self.language:
            self.code[self.language][-1] += data

    def handle_endtag(self, tag):
        if tag == "code":
            self.language = None


class PublishedSite(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        subprocess.run(["./z.py", "build", "docs"], cwd=ROOT, check=True)
        cls.pages = {path: Page(path) for path in OUTPUT.rglob("*.html")}

    def check_link(self, base, link):
        url = urljoin(base, link)
        parsed = urlsplit(url)
        if url.startswith(REPO):
            path = unquote(parsed.path).removeprefix(urlsplit(REPO).path)
            self.assertTrue((ROOT / path).is_file(), url)
        elif parsed.netloc == urlsplit(SITE).netloc:
            self.assertTrue(url.startswith(SITE), (base, link))
            path = OUTPUT / unquote(parsed.path).removeprefix(urlsplit(SITE).path)
            if parsed.path.endswith("/"):
                path /= "index.html"
            self.assertTrue(path.is_file(), (base, link))
            if parsed.fragment:
                self.assertIn(unquote(parsed.fragment), self.pages[path].ids, url)

    def test_links_and_search_index(self):
        for path, page in self.pages.items():
            base = urljoin(SITE, path.relative_to(OUTPUT).as_posix())
            for link in page.links:
                self.check_link(base, link)
        docs = json.loads((OUTPUT / "search/search_index.json").read_text())["docs"]
        for item in docs:
            self.check_link(SITE, item["location"])
        for lang in ("cn", "en"):
            self.assertFalse((OUTPUT / lang / "contributing").exists())
            self.assertFalse((OUTPUT / lang / "cluster-and-pools").exists())
            # Search must still match source containing punctuation across highlighted tokens.
            self.assertTrue(any(item["location"].startswith(f"{lang}/sdk/cpp/#")
                                and "pain::FileSystem::create(" in item["text"] for item in docs))

    def test_home_examples_match_guides(self):
        for lang, home in [("cn", OUTPUT), ("en", OUTPUT / "en")]:
            examples = self.pages[home / "index.html"].code
            self.assertEqual(list(examples), ["cpp", "bash", "cmake"])
            for language, guide in [("bash", "quickstart"), ("cmake", "sdk/cpp")]:
                blocks = self.pages[OUTPUT / lang / guide / "index.html"].code
                self.assertIn(examples[language][0], blocks[language])

    def test_quickstart_commands_and_output(self):
        cn, en = (self.pages[OUTPUT / lang / "quickstart/index.html"].code for lang in ("cn", "en"))
        self.assertEqual(cn, en)
        self.assertEqual(len(cn["bash"]), len(cn["output"]) + len(cn["output-table"]))
        opened = [line for block in cn["output"] for line in block.splitlines() if line.startswith("opened ")]
        self.assertEqual(len(opened), 2)
        self.assertRegex(opened[0], r"^opened streams /db/t042/wal file_id=[0-9a-f]{32}$")
        self.assertEqual(opened[0], opened[1])

    def test_same_signatures_and_examples_in_both_languages(self):
        signatures = [entry.signature for entry in entries() if entry.signature]
        self.assertTrue(signatures)
        snippets = [demo_excerpt("tracing"), demo_excerpt("open-stream")]
        for snippet in snippets:
            self.assertIn(snippet.splitlines()[0], DEMO.read_text())
        for lang in ("cn", "en"):
            folder = OUTPUT / lang / "sdk/cpp"
            page = self.pages[folder / "api/index.html"]
            self.assertEqual([block.strip() for block in page.code["cpp"]], signatures)
            example = self.pages[folder / "index.html"]
            self.assertEqual([block.strip() for block in example.code["cpp"]], snippets)


if __name__ == "__main__":
    unittest.main(verbosity=2)
