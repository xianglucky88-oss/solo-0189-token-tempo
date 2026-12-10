"""Write an observed replay as an exchange journal or as verified window records."""
from xml.etree import ElementTree as ET


def _fire(event, window):
    node = ET.SubElement(window, 'fire', station=event.label.station,
                         round=str(event.label.index), time=str(event.time))
    for cause in event.causes:
        fields = {'kind': cause.kind}
        if cause.channel is not None:
            fields['channel'] = cause.channel
        if cause.predecessor is not None:
            fields.update(station=cause.predecessor.station, round=str(cause.predecessor.index))
        ET.SubElement(node, 'cause', fields)


def write_journal(history, sink, *, rounds_per_window):
    if type(rounds_per_window) is not int or rounds_per_window < 1:
        raise ValueError('window width must be positive')
    sink.write(b'<replay>\n')
    current, first = None, None
    for event in history.events:
        window_start = event.label.index // rounds_per_window * rounds_per_window
        if window_start != first:
            if current is not None:
                sink.write(ET.tostring(current, encoding='utf-8') + b'\n')
            first = window_start
            stop = min(first + rounds_per_window, history.rounds)
            current = ET.Element('window', first=str(first), stop=str(stop))
        _fire(event, current)
    if current is not None:
        sink.write(ET.tostring(current, encoding='utf-8') + b'\n')
    sink.write(b'</replay>\n')


def as_record(window):
    return {
        'first': window.first,
        'stop': window.stop,
        'events': [
            {'station': event.label.station, 'round': event.label.index, 'time': str(event.time),
             'causes': [
                 {'kind': cause.kind, 'channel': cause.channel,
                  'predecessor': (cause.predecessor.station, cause.predecessor.index)
                  if cause.predecessor is not None else None}
                 for cause in event.causes]}
            for event in window.events],
    }
