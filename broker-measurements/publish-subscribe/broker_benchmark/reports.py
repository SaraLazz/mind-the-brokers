"""Incremental campaign results and endpoint lists suitable for another run."""
from collections import Counter
import csv
import json

from .runtime import write_json


LISTS = ('passed', 'partial', 'unreachable', 'failed', 'partial_publish',
         'partial_subscriptions', 'cleanup_failed')


def category(result):
    if result['passed']:
        return 'passed'
    if (result['publish_pubacks'] or result['publishers_with_retained_verified'] or
            result['cycle_counts'].get('suback', 0)):
        return 'partial'
    if result['outcome'] == 'connection_aborted' and not result['connection_successes']:
        return 'unreachable'
    return 'failed'


def csv_row(result):
    return dict(endpoint=result['endpoint'], status=category(result), passed=result['passed'],
                subscriber_connection_mode=result['subscriber_connection_mode'],
                subscriber_connections=result['subscriber_connections'],
                subscriber_disconnections=result['subscriber_disconnections'],
                subscriber_connection_attempts=result['subscriber_connection_attempts'],
                subscriber_reconnections=result['subscriber_reconnections'],
                outcome=result['outcome'], seconds=result['seconds'],
                proof_a_passed=result['proof_a_passed'], proof_b_passed=result['proof_b_passed'],
                publishers_connected=result['publisher_connections'],
                peak_publishers=result['peak_connected_publishers'],
                publishes_attempted=result['publish_attempts'], publishes_acked=result['publish_pubacks'],
                retained_verified=result['publishers_with_retained_verified'],
                cycles_attempted=result['cycles_attempted'], cycles_ok=result['cycle_counts'].get('ok', 0),
                subscriptions_acked=result['cycle_counts'].get('suback', 0),
                proof_messages_received=result['cycle_counts'].get('received', 0),
                unsubscriptions_acked=result['cycle_counts'].get('unsuback', 0),
                cycles_missing=result['cycles_not_attempted'],
                cleanup_failures=len(result['cleanup']['failed']))


class CampaignReports:
    def __init__(self, folder, total):
        self.folder, self.total = folder, total
        self.results = []
        self.counts = Counter()
        for name in LISTS:
            (folder / f'brokers_{name}.txt').write_text('')

    def append(self, result):
        result['status'] = category(result)
        self.results.append(result)
        self.counts[result['status']] += 1
        with (self.folder / 'results.jsonl').open('a') as stream:
            stream.write(json.dumps(result) + '\n')
        row = csv_row(result)
        with (self.folder / 'summary.csv').open('a', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=list(row))
            if len(self.results) == 1:
                writer.writeheader()
            writer.writerow(row)
        memberships = [result['status']]
        if result['publish_pubacks'] and not result['proof_b_passed']:
            memberships.append('partial_publish')
        if result['cycle_counts'].get('suback', 0) and not result['proof_a_passed']:
            memberships.append('partial_subscriptions')
        if result['cleanup']['failed']:
            memberships.append('cleanup_failed')
        for name in memberships:
            with (self.folder / f'brokers_{name}.txt').open('a') as stream:
                stream.write(result['endpoint'] + '\n')
        write_json(self.folder / 'progress.json', dict(completed=len(self.results), total=self.total,
                   remaining=self.total-len(self.results), statuses=dict(self.counts)))
