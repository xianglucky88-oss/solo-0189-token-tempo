"""Check releases and firings against end-to-end inventory conservation."""
from .buffers import inventory


def conserve(network, history):
    reports = inventory(network, history)
    return all(report['remaining'] == edge.tokens and report['peak'] >= edge.tokens
               for edge in network.channels for report in (reports[edge.key],))
