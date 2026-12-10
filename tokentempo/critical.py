"""Classify channel slack on a proven periodic phase assignment."""
def channel_slack(network, report):
    if not report.exact:
        raise ValueError('period must have a feasibility certificate')
    phases = dict(report.phases)
    return {e.key: phases[e.destination]-phases[e.source]-e.delay+report.period_floor*e.tokens
            for e in network.channels}
