"""Render the SDK reference and examples from the same checkout as the guides."""

from collections import defaultdict
from pathlib import Path
import re
from textwrap import dedent

from mkdocs.exceptions import PluginError
from mkdocs.structure.files import File

from sdk import ROOT, entries, translations

ASSETS = ROOT / "pctl/web/assets"
DEMO = ROOT / "src/examples/pain_demo/demo.cc"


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
