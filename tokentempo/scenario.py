"""Apply explicit channel revisions without changing station identities."""
from dataclasses import replace
from .model import Network


def revise(network, changes):
    if not changes.keys() <= {edge.key for edge in network.channels}:
        raise ValueError('unknown channel revision')
    updated = []
    for edge in network.channels:
        patch = changes.get(edge.key, {})
        if not patch.keys() <= {'delay', 'tokens'}:
            raise ValueError('revisions can change delay and tokens only')
        updated.append(replace(edge, **patch))
    return Network(network.stations, updated)
