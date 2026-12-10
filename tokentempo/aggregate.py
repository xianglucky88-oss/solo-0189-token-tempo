"""Summarize how frequently each physical channel constrains a destination."""
from collections import Counter


def cause_counts(history):
    labels = Counter()
    for event in history.events:
        for cause in event.causes:
            labels[cause.kind, cause.channel] += 1
    return dict(labels)
