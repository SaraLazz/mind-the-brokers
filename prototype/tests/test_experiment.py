"""Verify the experiment cannot report success from broker connections alone."""
import json
import shutil
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from run_experiment import archive_results, check_convergence, load_acknowledgments, check_welcome_updates


class ArchiveTests(unittest.TestCase):
    def test_archives_snapshots_and_events_without_in_progress_files(self):
        with tempfile.TemporaryDirectory() as directory:
            source, target = Path(directory)/'work', Path(directory)/'results'
            source.mkdir()
            (source/'client-2.json').write_text('{"connected": true}')
            (source/'client-2.tmp').write_text('{"connected":')
            nested = source/'client-2'
            nested.mkdir()
            (nested/'state.tmp').write_text('unfinished')
            (source/'client-2.events.jsonl').write_text('{"kind": "topic_attempt"}\n')
            archive_results(source, target)
            self.assertEqual(json.loads((target/'client-2.json').read_text()), {'connected': True})
            self.assertEqual((target/'client-2.events.jsonl').read_bytes(),
                             (source/'client-2.events.jsonl').read_bytes())
            self.assertEqual(list(target.rglob('*.tmp')), [])

    def test_snapshot_renamed_after_directory_scan_does_not_abort_archive(self):
        with tempfile.TemporaryDirectory() as directory:
            source, target = Path(directory)/'work', Path(directory)/'results'
            source.mkdir()
            state = source/'client-2.json'
            state.write_text('{"sequence": 1}')
            temporary = source/'client-2.tmp'
            temporary.write_text('{"sequence": 2}')
            original_copytree = shutil._copytree

            def rename_before_copy(entries, src, dst, *args, **kwargs):
                # Reproduce the reported race: copytree has listed the .tmp,
                # then the client commits it with an atomic rename.
                if Path(src) == source:
                    temporary.replace(state)
                return original_copytree(entries, src, dst, *args, **kwargs)

            with patch('shutil._copytree', side_effect=rename_before_copy):
                archive_results(source, target)
            self.assertEqual(json.loads((target/'client-2.json').read_text()), {'sequence': 2})
            self.assertFalse((target/'client-2.tmp').exists())

    def test_same_runtime_and_output_directory_needs_no_copy(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory)
            (source/'client-2.json').write_text('{}')
            with patch('shutil.copytree') as copytree:
                archive_results(source, source)
            copytree.assert_not_called()


class ConvergenceTests(unittest.TestCase):
    def setUp(self):
        self.now = time.time()
        self.states = {
            '1': self.state('relay', 'MASTER', True),
            '2': self.state('leaf', 'relay', False),
        }
        self.acks = {state['publisher_id']: self.ack(state) for state in self.states.values()}

    def state(self, publisher, parent, relay):
        return dict(publisher_id=publisher, parent_id=parent, is_relay=relay, connected=True,
                    observed_at=self.now, welcome_issued_at=self.now - 1,
                    controller_session='session', sequence=4)

    def ack(self, state):
        return dict(received_at=self.now, updates=2,
                    data=dict(subscriber_id=state['publisher_id'],
                              selected_publisher_id=state['parent_id'],
                              controller_session='session', sequence=3,
                              issued_at=self.now - 1))

    def check(self):
        return check_convergence(self.states, self.acks, 2, self.now)

    def test_rooted_bidirectional_graph(self):
        result = self.check()
        self.assertTrue(result['all_connected'])
        self.assertEqual(result['direct'], 1)
        self.assertEqual(result['indirect'], 1)
        self.assertEqual(result['paths']['2'], ['leaf', 'relay', 'MASTER'])

    def test_fresh_welcome_alone_is_not_success(self):
        self.acks.clear()
        self.assertEqual(self.check()['connected'], 0)

    def test_publish_only_accepts_rooted_graph_without_return_acks(self):
        self.acks.clear()
        result=check_convergence(self.states,self.acks,2,self.now,require_acks=False)
        self.assertTrue(result['all_connected'])
        self.assertEqual((result['direct'],result['indirect']),(1,1))
        self.assertEqual(self.check()['connected'],0)  # Default remains bidirectional.

    def test_publish_only_still_rejects_cycles_and_expired_welcomes(self):
        self.states['1']['welcome_issued_at']=self.now-100
        self.assertFalse(check_convergence(self.states,{},2,self.now,require_acks=False)['all_connected'])
        self.states['1']['welcome_issued_at']=self.now-1
        self.states['1']['parent_id']='leaf';self.states['2']['is_relay']=True
        result=check_convergence(self.states,{},2,self.now,require_acks=False)
        self.assertIn('cycle',result['pending'].values())

    def test_publish_window_requires_two_recent_distinct_current_selection_updates(self):
        state=self.states['1'];state['selection_id']='current'
        def receipt(seq,age=1,selection='current',session='session'):
            return dict(sequence=seq,received_at=self.now-age,selection_id=selection,controller_session=session)
        paths={'1':['relay','MASTER']}
        for history in [[],[receipt(1)],[receipt(1),receipt(1)],
                        [receipt(1,61),receipt(2)],
                        [receipt(1,selection='old'),receipt(2)],
                        [receipt(1,session='old'),receipt(2)]]:
            with self.subTest(history=history):
                state['recent_welcomes']=history
                result=check_welcome_updates(self.states,paths,self.now,60)
                self.assertEqual(result['recently_updated'],0)
        state['recent_welcomes']=[receipt(1,10),receipt(2,1)]
        self.assertEqual(check_welcome_updates(self.states,paths,self.now,60)['recently_updated'],1)

    def test_old_ack_and_single_ack_are_insufficient(self):
        self.acks['relay']['updates'] = 1
        self.assertFalse(self.check()['all_connected'])
        self.acks['relay']['updates'] = 2
        self.acks['leaf']['received_at'] -= 30
        self.assertFalse(self.check()['all_connected'])

    def test_cycles_cannot_pass(self):
        self.states['1']['parent_id'] = 'leaf'
        self.states['2']['is_relay'] = True
        self.acks = {s['publisher_id']: self.ack(s) for s in self.states.values()}
        self.assertEqual(self.check()['connected'], 0)
        self.assertIn('cycle', self.check()['pending'].values())

    def test_stale_snapshot_or_expired_welcome_cannot_pass(self):
        self.states['1']['observed_at'] -= 10
        self.assertEqual(self.check()['connected'], 0)
        self.states['1']['observed_at'] = self.now
        self.states['1']['welcome_issued_at'] -= 30
        self.assertEqual(self.check()['connected'], 0)

    def test_session_mismatch_cannot_pass(self):
        self.states['1']['controller_session'] = 'other-session'
        self.assertEqual(self.check()['connected'], 0)

    def test_parent_must_be_relay(self):
        self.states['1']['is_relay'] = False
        self.assertEqual(self.check()['connected'], 1)

    def test_previous_selection_ack_cannot_validate_a_new_selection(self):
        self.states['2']['selection_id']='new-selection'
        self.acks['leaf']['data']['selection_id']='old-selection'
        self.assertEqual(self.check()['connected'],1)
        self.acks['leaf']['data']['selection_id']='new-selection'
        self.assertTrue(self.check()['all_connected'])

    def test_ack_must_match_the_selected_broker(self):
        self.states['2']['broker']='new-broker'
        self.acks['leaf']['data']['selected_broker']='old-broker'
        self.assertEqual(self.check()['connected'],1)

    def test_ack_reader_handles_partial_lines_and_duplicate_sequences(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'acks.jsonl'
            event = self.acks['relay']
            text = json.dumps(dict(received_at=self.now, data=event['data']))
            path.write_text(text + '\n' + text[:10])
            acks = {}
            offset = load_acknowledgments(path, 0, acks)
            self.assertEqual(acks['relay']['updates'], 1)
            with path.open('a') as output:
                output.write(text[10:] + '\n')
            load_acknowledgments(path, offset, acks)
            self.assertEqual(acks['relay']['updates'], 1)
            self.assertEqual(len(acks), 1)

    def test_late_previous_selection_ack_cannot_replace_a_newer_ack(self):
        old=dict(self.acks['relay']['data'],selection_id='old',issued_at=self.now-2,sequence=3)
        new=dict(old,selection_id='new',issued_at=self.now-1,sequence=4)
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'acks.jsonl'
            path.write_text(''.join(json.dumps(dict(received_at=self.now+i,data=data))+'\n'
                                    for i,data in enumerate([old,new,old])))
            acknowledgments={}
            load_acknowledgments(path,0,acknowledgments)
            self.assertEqual(acknowledgments['relay']['data']['selection_id'],'new')


if __name__ == '__main__':
    unittest.main()
