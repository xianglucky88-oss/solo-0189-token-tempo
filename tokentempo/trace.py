"""Trace all tied causes or select one reproducible critical chain."""
def critical_chain(history, label):
    path = []
    while label is not None:
        event = history.by_label[label]
        path.append(event)
        label = next((cause.predecessor for cause in event.causes if cause.predecessor is not None), None)
    return tuple(path)


def causal_closure(history, label):
    todo, seen = [label], set()
    while todo:
        entry = todo.pop()
        if entry not in seen:
            seen.add(entry)
            todo.extend(c.predecessor for c in history.by_label[entry].causes if c.predecessor is not None)
    return tuple(event for event in history.events if event.label in seen)
