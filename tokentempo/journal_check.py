"""Reconcile a journal's window coverage and causal history with the network."""
from .history import History
from .journal_xml import JournalContent, read_windows
from .verify import verify


def inspect_journal(network, source, releases=None, *, max_events=100000):
    """Return immutable verified windows only after the entire run has passed."""
    if type(max_events) is not int or max_events < 0:
        raise ValueError('invalid event limit')
    windows = read_windows(source)
    stop = 0
    for window in windows:
        if window.first != stop or window.stop <= stop:
            raise JournalContent('journal windows must cover consecutive nonempty round ranges')
        if any(not window.first <= event.label.index < window.stop for event in window.events):
            raise JournalContent('event is outside its round window')
        stop = window.stop
        count = len(network.stations) * (window.stop - window.first)
        if len(window.events) != count:
            raise JournalContent('window does not cover every station firing')
        if stop * len(network.stations) > max_events:
            raise JournalContent('journal exceeds the event limit')
    history = History.create((event for window in windows for event in window.events), stop)
    if not verify(network, history, releases):
        raise JournalContent('journal disagrees with the earliest firing times or critical causes')
    return windows
