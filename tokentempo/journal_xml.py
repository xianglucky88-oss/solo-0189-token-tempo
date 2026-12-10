"""Read the complete XML replay journal and decode its event records."""
from dataclasses import dataclass
from fractions import Fraction
from xml.etree import ElementTree as ET

from .event import Cause, Event, Label


class JournalSyntax(ValueError):
    """The bytes do not form a complete supported XML document."""


class JournalContent(ValueError):
    """The document contains an invalid replay record."""


@dataclass(frozen=True)
class Window:
    first: int
    stop: int
    events: tuple


class _Tree(ET.TreeBuilder):
    def doctype(self, name, public_id, system_id):
        raise JournalSyntax('journal XML does not allow document type declarations')


def _element(node, tag, attributes=()):
    if node.tag != tag or set(node.attrib) != set(attributes):
        raise JournalContent(f'invalid {tag} record')
    if (node.text and node.text.strip()) or (node.tail and node.tail.strip()):
        raise JournalContent(f'unexpected text in {tag} record')


def _index(raw):
    if not raw.isascii() or not raw.isdecimal():
        raise JournalContent('invalid round number')
    try:
        return int(raw)
    except ValueError as exc:
        raise JournalContent('round number too large') from exc


def _cause(node):
    kind = node.get('kind')
    if kind == 'release':
        _element(node, 'cause', ('kind',))
        cause = Cause(kind)
    elif kind == 'initial_token':
        _element(node, 'cause', ('kind', 'channel'))
        cause = Cause(kind, node.get('channel'))
    elif kind in ('order', 'channel'):
        fields = ('kind', 'station', 'round')
        _element(node, 'cause', (*fields, 'channel') if kind == 'channel' else fields)
        cause = Cause(kind, node.get('channel'), Label(node.get('station'), _index(node.get('round'))))
    else:
        raise JournalContent('unknown event cause')
    if len(node):
        raise JournalContent('unexpected element inside event cause')
    return cause


def _event(node):
    _element(node, 'fire', ('station', 'round', 'time'))
    try:
        time = Fraction(node.get('time'))
    except (ValueError, ZeroDivisionError) as exc:
        raise JournalContent('invalid firing time') from exc
    return Event(Label(node.get('station'), _index(node.get('round'))), time, tuple(map(_cause, node)))


def read_windows(source):
    """Read a binary file-like object to EOF before returning any windows."""
    try:
        root = ET.parse(source, parser=ET.XMLParser(target=_Tree())).getroot()
    except ET.ParseError as exc:
        raise JournalSyntax(str(exc)) from exc
    _element(root, 'replay')
    windows = []
    for block in root:
        _element(block, 'window', ('first', 'stop'))
        windows.append(Window(_index(block.get('first')), _index(block.get('stop')), tuple(map(_event, block))))
    return tuple(windows)
