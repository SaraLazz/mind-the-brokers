"""Smoke-test the real prototype on private loopback Mosquitto listeners."""
import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mosquitto', required=True)
    parser.add_argument('--controller-brokers', type=int, default=0)
    parser.add_argument('--discovery-mode', choices=['full','known-topics'], default='full')
    parser.add_argument('--traffic-mode', choices=['bidirectional','publish-only'], default='bidirectional')
    parser.add_argument('--topic-count', type=int, default=8)
    parser.add_argument('--clients', type=int, default=4)
    parser.add_argument('--broker-count', type=int, default=3)
    parser.add_argument('--relay-probability', type=float, default=1)
    parser.add_argument('--relay-broker-fraction', type=float, default=.67)
    parser.add_argument('--welcome-interval', type=float, default=1)
    parser.add_argument('--publisher-timeout', type=float, default=15)
    parser.add_argument('--discovery-wait', type=float, default=.1)
    parser.add_argument('--stable-seconds', type=float, default=3)
    parser.add_argument('--timeout', type=float, default=90)
    parser.add_argument('--mqtt-timeout', type=float, default=1)
    parser.add_argument('--connect-attempts', type=int, default=2)
    parser.add_argument('--retry-delay', type=float, default=.05)
    parser.add_argument('--resource-interval', type=float, default=.5)
    parser.add_argument('--checkpoint-interval', type=float, default=2)
    parser.add_argument('--output',type=Path,default=Path(tempfile.gettempdir())/'mqtt-overlay-local-test')
    args=parser.parse_args()
    if not 1 <= args.broker_count <= 250:
        parser.error('--broker-count must be between 1 and 250')
    addresses=[f'127.0.0.{n}' for n in range(1,args.broker_count+1)]
    with tempfile.TemporaryDirectory(prefix='overlay-mosquitto-') as temp:
        folder=Path(temp)
        cfg=folder/'mosquitto.conf'
        cfg.write_text(''.join(f'listener 1883 {ip}\n' for ip in addresses)
                       +'allow_anonymous true\npersistence false\nlog_type error\n')
        brokers=folder/'brokers.txt';brokers.write_text('\n'.join(addresses)+'\n')
        with (folder/'broker.log').open('w+') as log:
            process=subprocess.Popen([args.mosquitto,'-c',str(cfg)],stdout=log,stderr=log)
            try:
                for _ in range(100):
                    if process.poll() is not None:
                        log.seek(0);raise RuntimeError(log.read())
                    try:
                        with socket.create_connection((addresses[-1],1883),timeout=.1):pass
                        break
                    except OSError:time.sleep(.05)
                else:raise RuntimeError('Mosquitto did not start')
                before=set(args.output.glob('*/report.json'))
                command=[sys.executable,str(ROOT/'run_experiment.py'),
                         '--brokers-file',str(brokers),'--broker-limit',str(args.broker_count),'--skip-preflight',
                         '--clients',str(args.clients),'--relay-probability',str(args.relay_probability),
                         '--relay-broker-fraction',str(args.relay_broker_fraction),
                         '--topic-count',str(args.topic_count),'--discovery-mode',args.discovery_mode,
                         '--traffic-mode',args.traffic_mode,
                         '--welcome-interval',str(args.welcome_interval),'--publisher-timeout',str(args.publisher_timeout),
                         '--discovery-wait',str(args.discovery_wait),'--mqtt-timeout',str(args.mqtt_timeout),
                         '--connect-attempts',str(args.connect_attempts),'--retry-delay',str(args.retry_delay),
                         '--stable-seconds',str(args.stable_seconds),'--timeout',str(args.timeout),
                         '--resource-interval',str(args.resource_interval),
                         '--checkpoint-interval',str(args.checkpoint_interval),
                         '--controller-brokers',str(args.controller_brokers),
                         '--output',str(args.output),'--runtime-root',str(folder/'work')]
                if args.controller_brokers:command.append('--require-relay')
                result=subprocess.run(command,cwd=ROOT,timeout=args.timeout+60)
                reports=set(args.output.glob('*/report.json'))-before
                assert len(reports)==1,reports
                file=reports.pop();report=json.loads(file.read_text())
                assert result.returncode==0 and report['outcome']=='converged',report['outcome']
                assert report['convergence']['connected']==args.clients,report['convergence']
                if args.relay_probability==1:
                    assert report['metrics']['actual_relays']==args.clients
                elif args.relay_probability==0:
                    assert report['metrics']['actual_relays']==0
                assert report['discovery_mode']==args.discovery_mode
                assert report['traffic_mode']==args.traffic_mode
                if args.traffic_mode=='publish-only':
                    assert not report['controller_acks']
                    assert not (file.parent/'controller-acks.jsonl').exists()
                    assert report['convergence']['recently_updated']==args.clients
                    counts=report['metrics']['application_and_transport_event_counts']
                    assert not any(counts.get(k,0) for k in ['ack_sent','ack_forward','controller_ack'])
                    assert not any('CMD_ACK' in k or 'SYNC_ACK' in k or k.endswith(':status')
                                   for k in report['metrics']['application_message_types'])
                    for state in report['states'].values():
                        assert state['status_enabled'] is False
                    root_events=[json.loads(s) for s in (file.parent/'controller.events.jsonl').read_text().splitlines()]
                    assert not any(e['kind']=='subscribe_ack' for e in root_events)
                if args.discovery_mode=='known-topics':
                    manifest=json.loads((file.parent/'known_topics_manifest.json').read_text())
                    assert manifest['topic_count']==args.topic_count
                    assert (file.parent/'known_topics.csv').exists()
                    mapping=json.loads((file.parent/'controller/dir/tga/brokers_command_topic_mapping.json').read_text())
                    planned={b:{v['topic']} for b,v in mapping.items()}
                    for state in report['states'].values():
                        for item in state['relay_topics']:
                            planned.setdefault(item['broker'],set()).add(item['topic'])
                    attempts=0
                    for events in file.parent.glob('client-*.events.jsonl'):
                        for line in events.read_text().splitlines():
                            event=json.loads(line)
                            if event['kind']=='topic_attempt':
                                assert event['topic'] in planned[event['broker']],event
                                attempts+=1
                    assert attempts>0
                if args.controller_brokers:
                    assert report['convergence']['indirect']>0
                for name in ['clients.csv','brokers.csv','timeline.csv','resources.csv','connection_errors.csv',
                             'topic_discards.csv','publisher_discards.csv','config.json']:
                    assert (file.parent/name).exists(),name
                assert all(item['cleared'] for item in report['retained_cleanup'])
                print('REAL MQTT PROTOTYPE VERIFIED:',file,flush=True)
                return 0
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:process.wait(3)
                    except subprocess.TimeoutExpired:process.kill();process.wait()


if __name__=='__main__':
    raise SystemExit(main())
