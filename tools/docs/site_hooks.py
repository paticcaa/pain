"""Render the SDK reference and examples from the same checkout as the guides."""

from collections import defaultdict
from functools import cache
from html import escape, unescape
from pathlib import Path
import re
from textwrap import dedent

from mkdocs.exceptions import PluginError
from mkdocs.structure.files import File
import pygments
from pygments.formatters import HtmlFormatter
from pygments.lexers import TextLexer, get_lexer_by_name
from pygments.token import Name, Text
from pygments.util import ClassNotFound

from sdk import ROOT, entries, translations

ASSETS = ROOT / "pctl/web/assets"
DEMO = ROOT / "src/examples/pain_demo/demo.cc"


@cache
def code_lexer(language):
    try:
        lexer = get_lexer_by_name(language)
    except ClassNotFound:
        return TextLexer()
    if language == "cpp":
        # Use the same public names as the generated reference.
        api = entries()
        types = [entry.name for entry in api if "::" not in entry.name]
        methods = [entry.name.split("::")[-1] for entry in api if "::" in entry.name and "(" in entry.signature]
        lexer.add_filter("highlight", names=types, tokentype=Name.Class)
        lexer.add_filter("highlight", names=methods, tokentype=Name.Function)
    return lexer


def shell_tokens(tokens):
    """BashLexer leaves external commands and their options as plain text."""
    first = True
    for kind, value in tokens:
        if kind is Text and value.startswith("-"):
            kind = Name.Attribute
        elif kind is Text and first:
            kind = Name.Function
        yield kind, value
        if value.strip() or "\n" in value:
            first = value.endswith("\n")


def on_post_page(output, page, config):
    """Highlight fenced code after MkDocs indexes the unbroken source text."""
    english = page.file.src_uri.startswith("en/")

    def render(match):
        language = match[1] or "text"
        if language in {"output", "output-table"}:
            label = "Output excerpt" if english else "输出节选"
            # Keep long values such as file IDs intact on narrow screens.
            content = match[2].replace("=", "=<wbr>") if language == "output" else match[2]
            return (
                f'<div class="command-output"><span>{label}</span>'
                f'<pre><code class="language-{language}">{content}</code></pre></div>'
            )
        lexer = code_lexer(language)
        label = lexer.name
        if isinstance(lexer, TextLexer):
            label = "Text" if english else "纯文本"
        tokens = lexer.get_tokens(unescape(match[2]))
        if language == "bash":
            tokens = shell_tokens(tokens)
        code = pygments.format(tokens, HtmlFormatter(nowrap=True))
        return (
            f'<div class="code-block"><div class="code-bar"><span>{escape(label)}</span></div>'
            f'<pre><code class="language-{language}">{code}</code></pre></div>'
        )

    return re.sub(r'<pre><code(?: class="language-([\w+.-]+)")?>([^<]*)</code></pre>', render, output)


def render_api(api, repo, chinese):
    translated = translations(api) if chinese else {}
    by_name = defaultdict(list)
    for entry in api:
        by_name[entry.name].append(entry)
    sections = []
    for name, group in by_name.items():
        if "::" in name:
            sections.append(f"### {name}")
        else:
            path = group[0].source.relative_to(ROOT)
            sections.append(f'<a class="source" href="{repo}/blob/main/{path}">{path.name}</a>')
            sections.append(f"## {name}")
        for entry in group:
            if entry.signature:
                sections.append(f"```cpp\n{entry.signature}\n```")
            params = []
            for key, text in entry.comments.items():
                value = translated[text] if chinese else text
                if not key:
                    sections.append(value)
                elif key == "@return":
                    label = "返回值" if chinese else "Returns"
                    params.append(f"- **{label}** {value}")
                else:
                    params.append(f"- `{key}` {value}")
            if params:
                sections.append("\n".join(params))
    return "\n\n".join(sections)


def demo_excerpt(name):
    parts = DEMO.read_text().split(f"//! [{name}]")
    if len(parts) != 3 or not parts[1].strip():
        raise PluginError(f"{DEMO}: expected one {name} snippet")
    return dedent(parts[1]).strip()


def on_files(files, config):
    code_lexer.cache_clear()
    files.append(File.generated(config, "logo.svg", content=(ASSETS / "logo.svg").read_bytes()))


def on_env(env, config, files):
    # Reuse the logo and 24 x 24 icon paths from the Rinne console.
    source = (ASSETS / "ui.js").read_text()
    env.globals["icons"] = dict(re.findall(r"^  (\w+): '([^']+)',", source, re.MULTILINE))


def on_page_markdown(markdown, page, config, files):
    path = page.file.src_uri
    markdown = markdown.partition("<!-- repository-only -->")[0]
    # Preserve working GitHub-relative links in the original Markdown guides.
    to_root = "../" * len(Path(path).parts)
    markdown = markdown.replace(f"]({to_root}", f"]({config.repo_url}/blob/main/")
    if path.endswith("/sdk/cpp/api.md"):
        sections = {"<!-- sdk_reference -->": render_api(entries(), config.repo_url, path.startswith("cn/"))}
    elif path.endswith("/sdk/cpp/index.md"):
        sections = {
            f"<!-- pain_demo:{name} -->": f"```cpp\n{demo_excerpt(name)}\n```"
            for name in ("tracing", "open-stream")
        }
    else:
        return markdown
    for marker, content in sections.items():
        if markdown.count(marker) != 1:
            raise PluginError(f"{path}: expected one {marker} marker")
        markdown = markdown.replace(marker, content)
    return markdown
