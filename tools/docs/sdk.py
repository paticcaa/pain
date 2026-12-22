"""Extract public C++ declarations and their adjacent Doxygen comments."""

from dataclasses import dataclass
from pathlib import Path
import re

from mkdocs.exceptions import PluginError
import polib
from tree_sitter import Language, Parser
import tree_sitter_cpp

ROOT = Path(__file__).resolve().parents[2]
HEADERS = ROOT / "include/pain"
CATALOG = Path(__file__).with_name("sdk.zh_CN.po")
CPP = Language(tree_sitter_cpp.language())


@dataclass
class Entry:
    name: str
    source: Path
    signature: str
    comments: dict[str, str]


def documentation(node, source, parameters=(), returns=False):
    """Read contiguous /// lines and check each overload against its own declaration."""
    where = f"{source}:{node.start_point.row + 1}"
    lines = []
    previous = node.prev_named_sibling
    while previous and previous.type == "comment" and previous.text.startswith(b"///"):
        if previous.end_point.row + 1 != node.start_point.row:
            break
        lines.append(previous.text[3:].decode().strip())
        node, previous = previous, previous.prev_named_sibling
    if lines == ["@internal"]:
        return None
    parts = {}
    key = ""
    for line in reversed(lines):
        if line.startswith("@"):
            tag, _, line = line.partition(" ")
            if tag == "@param":
                key, _, line = line.partition(" ")
            elif tag == "@return":
                key = tag
            else:
                raise PluginError(f"{where}: unsupported documentation tag {tag}")
            if not key or key in parts:
                raise PluginError(f"{where}: missing or duplicate {tag} name")
        parts[key] = (parts.get(key, "") + " " + line).strip()
    if not parts or not all(parts.values()):
        raise PluginError(f"{where}: missing /// documentation")
    if set(parts) - {"", "@return"} != set(parameters):
        raise PluginError(f"{where}: expected @param for {list(parameters)}")
    if ("@return" in parts) != returns:
        raise PluginError(f"{where}: missing or unexpected @return")
    return parts


def declarator(node):
    while node.type in ("pointer_declarator", "reference_declarator"):
        node = node.named_children[-1]
    return node


def public_members(owner, decl, source):
    public = decl.type == "struct_specifier"
    for member in decl.child_by_field_name("body").named_children:
        if member.type == "access_specifier":
            public = member.text == b"public"
            continue
        if not public or member.type in ("comment", "friend_declaration"):
            continue
        if any(child.type == "delete_method_clause" for child in member.named_children):
            continue
        names = member.children_by_field_name("declarator")
        if len(names) != 1 or member.type not in ("field_declaration", "declaration", "function_definition"):
            raise PluginError(f"{source}: unsupported public declaration {member.text!r}")
        item = declarator(names[0])
        name = item.child_by_field_name("declarator") or item
        parameters = []
        returns = False
        if args := item.child_by_field_name("parameters"):
            result = member.child_by_field_name("type")
            returns = result is not None and (result.text != b"void" or item != names[0])
            for arg in args.named_children:
                if arg.type == "comment":
                    continue
                param = arg.child_by_field_name("declarator")
                if not param:
                    raise PluginError(f"{source}: name the public parameter {arg.text!r}")
                parameters.append(declarator(param).text.decode())
        comments = documentation(member, source, parameters, returns)
        if comments is not None:
            body = member.child_by_field_name("body")
            end = body.start_byte - member.start_byte if body else len(member.text)
            signature = member.text[:end].decode().rstrip(" ;") + ";"
            yield Entry(f"{owner}::{name.text.decode()}", source, signature, comments)


def entries(headers=HEADERS):
    parser = Parser(CPP)
    groups = {}
    for path in sorted([*headers.glob("*.h"), *headers.glob("base/*_id.h")]):
        root = parser.parse(path.read_bytes()).root_node
        if root.has_error:
            raise PluginError(f"Cannot parse {path}")
        for ns in root.named_children:
            if ns.type != "namespace_definition" or ns.child_by_field_name("name").text != b"pain":
                continue
            for decl in ns.child_by_field_name("body").named_children:
                if decl.type in ("namespace_definition", "comment", "static_assert_declaration"):
                    continue
                record = decl.type in ("class_specifier", "struct_specifier")
                if record and not decl.child_by_field_name("body"):  # forward declaration
                    continue
                if record or decl.type in ("alias_declaration", "enum_specifier"):
                    name = decl.child_by_field_name("name")
                elif decl.type == "declaration" and any(child.text == b"constexpr" for child in decl.named_children):
                    items = decl.children_by_field_name("declarator")
                    if len(items) != 1 or items[0].type != "init_declarator":
                        raise PluginError(f"{path}: expected a single named SDK constant")
                    name = items[0].child_by_field_name("declarator")
                else:
                    raise PluginError(f"{path}: unsupported SDK declaration {decl.text!r}")
                name = name.text.decode()
                comments = documentation(decl, path)
                if comments is None:
                    continue
                signature = "" if record else decl.text.decode().removesuffix(";") + ";"
                groups[name] = [Entry(name, path, signature, comments)]
                if record:
                    members = public_members(name, decl, path)
                    groups[name].extend(sorted(members, key=lambda m: "::~" in m.name))
    # Follow the order in which an application acquires handles.
    order = [
        "FileSystem", "PoolOptions", "Pool", "OpenOptions", "OpenMode", "Redundancy",
        "Replication", "ErasureCoding", "FailureDomain", "FileStream", "FileID", "ChunkID", "Controller", "Status",
    ]
    return [entry for name in dict.fromkeys([*order, *groups]) for entry in groups.get(name, [])]


def messages(api):
    result = {}
    for entry in api:
        for message in entry.comments.values():
            result.setdefault(message, []).append(entry.name)
    return result


def update_catalog(api, path=CATALOG):
    old = {entry.msgid: entry for entry in polib.pofile(path)} if path.exists() else {}
    catalog = polib.POFile(wrapwidth=0)
    catalog.metadata = {"Language": "zh_CN", "Content-Type": "text/plain; charset=UTF-8"}
    for message, names in messages(api).items():
        entry = old.get(message) or polib.POEntry(msgid=message)
        entry.comment = ", ".join(dict.fromkeys(names))
        catalog.append(entry)
    catalog.save(path)


def translations(api, path=CATALOG):
    catalog = polib.pofile(path, check_for_duplicates=True)
    translated = {entry.msgid: entry.msgstr.strip() for entry in catalog.translated_entries()}
    missing = set(messages(api)) ^ translated.keys()
    if missing or len(catalog) != len(translated):
        raise PluginError(f"Run python3 tools/docs/sdk.py and translate {path.name}: {sorted(missing)}")
    for source, target in translated.items():
        if not target or sorted(re.findall(r"`[^`]+`", source)) != sorted(re.findall(r"`[^`]+`", target)):
            raise PluginError(f"{path.name}: preserve code spans when translating {source!r}")
    return translated


if __name__ == "__main__":
    update_catalog(entries())
