"""Application-level calibration from the archived publish-only prototype.

Boundaries here are explicitly coarser than the canonical packet/API-boundary
contract. Only identifiable operations are retained. No synthetic fallback,
negative-delay clipping, or cumulative welcome-age-as-hop-latency is used.
"""
from collections import Counter, defaultdict
from dataclasses import dataclass, field
import hashlib
import json
import math
from pathlib import Path
import random

from .timing import DELAYS


BOUNDARIES = {
    "client_start": "config.launched_at -> discovery_started.at",
    "origin_start": "config.launched_at -> controller.node_ready.at",
    "first_topic_prepare": "discovery_started -> first topic_attempt",
    "next_topic_prepare": "UNSUBACK -> next topic_attempt at the same broker",
    "connect": "connection_attempt -> connection_success, unique outstanding connection context",
    "subscribe_ack": "topic_attempt -> SUBACK, excluding attempts containing CONNECT",
    "unsubscribe_ack": "topic_rejected -> UNSUBACK: complete application cleanup phase",
    "publish_ack": "application_publish_attempt -> application_publish(ok), excluding CONNECT",
    "retained_delivery": "topic_attempt -> first retained callback, excluding CONNECT",
    "live_delivery": "publisher application_publish_attempt -> receiver raw callback; unique matched accepted sequence",
    "message_check": "raw callback -> candidate_seen or welcome_accepted for that same unambiguous reception",
    "origin_build": "original issued_at -> controller application_publish_attempt; payload timestamp or age-based proxy",
    "forward_queue": "matching welcome_accepted -> relay_forward_started, before any preparation/CONNECT",
    "forward_prepare": "relay_forward_started -> application_publish_attempt at that destination",
}


@dataclass
class Reservoir:
    limit: int
    rng: object
    count: int = 0
    mean: float = 0
    m2: float = 0
    minimum: float = math.inf
    maximum: float = -math.inf
    values: list = field(default_factory=list)

    def add(self, value):
        self.count += 1
        delta = value-self.mean
        self.mean += delta/self.count
        self.m2 += delta*(value-self.mean)
        self.minimum = min(self.minimum,value)
        self.maximum = max(self.maximum,value)
        if len(self.values)<self.limit:
            self.values.append(value)
        else:
            i=self.rng.randrange(self.count)
            if i<self.limit:
                self.values[i]=value

    def summary(self):
        return {"observations":self.count,"retained_samples":len(self.values),
                "mean":self.mean,"sample_std":math.sqrt(max(0,self.m2)/(self.count-1)) if self.count>1 else None,
                "min":self.minimum,"max":self.maximum}


class LegacyCalibration:
    def __init__(self, sample_limit=2000, seed=73):
        if sample_limit<1:
            raise ValueError("sample_limit must be positive")
        self.limit=sample_limit
        self.seed=seed
        self.rng=random.Random(seed)
        self.samples={}
        self.by_broker={}
        self.issues=Counter()
        self.counts=Counter()
        self.runs=[]
        self.manifest=[]
        self.parameters=defaultdict(set)
        self.source_versions=defaultdict(set)

    def add(self,key,value,broker=None):
        if isinstance(value,bool) or not isinstance(value,(int,float)) or not math.isfinite(value) or value<0:
            self.issues[f"{key}:negative_or_invalid_excluded"]+=1
            return
        bank=self.samples.setdefault(key,Reservoir(self.limit,self.rng))
        bank.add(float(value))
        if broker is not None:
            bank=self.by_broker.setdefault(str(broker),{}).setdefault(key,Reservoir(self.limit,self.rng))
            bank.add(float(value))

    def read_events(self,path):
        rows=[]
        digest=hashlib.sha256()
        with path.open('rb') as stream:
            for line in stream:
                digest.update(line)
                try:
                    row=json.loads(line)
                except ValueError:
                    self.issues['malformed_json_excluded']+=1
                    continue
                if (not isinstance(row,dict) or not isinstance(row.get('kind'),str)
                    or not isinstance(row.get('elapsed'),(int,float))
                    or not isinstance(row.get('at'),(int,float))
                    or not math.isfinite(row['elapsed']) or not math.isfinite(row['at'])):
                    self.issues['invalid_event_excluded']+=1
                    continue
                rows.append(row)
        if any(a['elapsed']>b['elapsed'] for a,b in zip(rows,rows[1:])):
            raise ValueError(f"Nonmonotonic per-process event order: {path}")
        self.manifest.append({'file':str(path.resolve()),'sha256':digest.hexdigest()})
        return rows

    def process_run(self,directory):
        directory=Path(directory)
        cfg=json.loads((directory/'config.json').read_text())
        report=json.loads((directory/'report.json').read_text())
        if cfg.get('status_messages_enabled') is not False or cfg.get('discovery_mode')!='full':
            raise ValueError("This legacy adapter requires full-discovery, publish-only logs")
        launched=cfg.get('launched_at')
        if not isinstance(launched,(int,float)) or not math.isfinite(launched):
            raise ValueError("The run needs config.launched_at as its common time origin")
        self.runs.append({'run':directory.name,'run_id':cfg.get('run_id'),
                          'config_sha256':hashlib.sha256((directory/'config.json').read_bytes()).hexdigest()})
        for key in ('welcome_interval','discovery_wait','publisher_timeout','mqtt_timeout','retry_delay',
                    'connect_attempts','requested_clients','requested_brokers','relay_probability','topic_count'):
            self.parameters[key].add(cfg.get(key))
        for key,value in cfg.get('source_sha256',{}).items():
            self.source_versions[key].add(value)
        states=report.get('states',{})
        if not isinstance(states,dict):
            raise ValueError("Legacy report.states must map client identities to states")
        # Original timestamps carried in the final observed payload are more
        # precise than reconstruction from age and are preferred when present.
        direct_issued=defaultdict(set)
        for state in states.values():
            seq,issued=state.get('sequence'),state.get('welcome_issued_at')
            if isinstance(seq,int) and isinstance(issued,(int,float)) and math.isfinite(issued):
                direct_issued[seq].add(issued)
        publications=defaultdict(list)
        accepted_receptions=[]
        age_proxies=defaultdict(list)
        jobs=[]
        incoming=defaultdict(list)
        files=[directory/'controller.events.jsonl',*sorted(directory.glob('client-*.events.jsonl'))]
        for path in files:
            if not path.is_file():
                raise ValueError(f"Missing event file: {path}")
            controller=path.name=='controller.events.jsonl'
            identity='MASTER' if controller else path.name[len('client-'):-len('.events.jsonl')]
            state=states.get(identity,{})
            publisher_id='MASTER' if controller else state.get('publisher_id')
            if publisher_id is None:
                raise ValueError(f"Missing publisher identity for {path.name}")
            rows=self.read_events(path)
            self._process_node(rows,controller,publisher_id,launched,publications,
                               accepted_receptions,age_proxies,jobs,incoming)
        # Join only messages whose immediate publisher, broker and source
        # sequence identify one submitted operation. Never use welcome_age here.
        for reception in accepted_receptions:
            if reception['rx'].get('retained') is not False:
                continue
            key=(reception['publisher'],reception['broker'],reception['sequence'])
            ops=publications.get(key,[])
            if len(ops)!=1 or not ops[0]['queued'] or ops[0].get('ambiguous'):
                self.issues['live_delivery:ambiguous_or_unsubmitted_excluded']+=1
                continue
            op=ops[0]
            if op['connected_during']:
                self.issues['live_delivery:contains_connect_excluded']+=1
                continue
            self.add('live_delivery',reception['rx']['at']-op['start']['at'],reception['broker'])
        origin_brokers=defaultdict(set)
        for publisher,broker,seq in publications:
            if publisher=='MASTER':
                origin_brokers[seq].add(broker)
        for (publisher,broker,seq),ops in publications.items():
            if publisher!='MASTER' or len(ops)!=1:
                continue
            if len(origin_brokers[seq])!=1:
                self.issues['origin_build:nonunique_source_sequence_excluded']+=1
                continue
            exact=direct_issued.get(seq,set())
            if len(exact)==1:
                issued=next(iter(exact))
                self.counts['origin_build:payload_timestamp']+=1
            elif not exact and age_proxies.get(seq):
                issued=min(age_proxies[seq])
                self.counts['origin_build:age_reconstruction_proxy']+=1
            else:
                self.issues['origin_build:missing_or_inconsistent_issued_at_excluded']+=1
                continue
            self.add('origin_build',ops[0]['start']['at']-issued,broker)
        for job in jobs:
            op=job.get('publication')
            if not op:
                self.issues['forward_prepare:no_publish_attempt_excluded']+=1
                continue
            broker=job['start']['broker']
            self.add('forward_prepare',op['start']['elapsed']-job['start']['elapsed'],broker)
            candidates=incoming.get((job['node'],op['start'].get('sequence')),[])
            if len(candidates)!=1:
                self.issues['forward_queue:ambiguous_input_welcome_excluded']+=1
                continue
            value=job['start']['elapsed']-candidates[0]['elapsed']
            if value<0:
                self.issues['forward_queue:message_replaced_after_job_start_excluded']+=1
                continue
            self.add('forward_queue',value,broker)
        self.counts['runs_processed']+=1

    def _process_node(self,rows,controller,publisher_id,launched,publications,receptions,
                      age_proxies,jobs,incoming):
        discovery=None
        first=True
        previous_unsub=None
        trial=None
        connections={}
        pending_pub={}
        pending_job={}
        raw=[]
        decoded=None
        checks=[]
        for row in rows:
            kind=row['kind']
            b=row.get('broker')
            elapsed=row['elapsed']
            if kind=='node_ready' and controller:
                self.add('origin_start',row['at']-launched)
            elif kind=='discovery_started' and not controller:
                discovery=row
                self.add('client_start',row['at']-launched)
            elif kind=='topic_attempt':
                if first and discovery:
                    self.add('first_topic_prepare',elapsed-discovery['elapsed'],b)
                elif previous_unsub and previous_unsub['broker']==b:
                    self.add('next_topic_prepare',elapsed-previous_unsub['elapsed'],b)
                elif previous_unsub:
                    self.issues['next_topic_prepare:broker_transition_excluded']+=1
                first=False
                previous_unsub=None
                trial={'start':row,'connected_during':False,'rejected':None,'retained_seen':False}
                raw=[]
                decoded=None
            elif kind=='connection_attempt':
                key=(b,row.get('purpose'))
                if key in connections:
                    self.issues['connect:unclosed_previous_attempt_replaced']+=1
                connections[key]=row
                if trial and trial['start']['broker']==b:
                    trial['connected_during']=True
                if b in pending_pub:
                    pending_pub[b]['connected_during']=True
            elif kind=='connection_success':
                start=connections.pop((b,row.get('purpose')),None)
                if start:
                    self.add('connect',elapsed-start['elapsed'],b)
                else:
                    self.issues['connect:missing_start_excluded']+=1
            elif kind in ('connection_lost','connection_end','connection_closed'):
                connections.pop((b,row.get('purpose')),None)
            elif kind=='transport_error' and row.get('phase')=='connect':
                connections.pop((b,row.get('purpose')),None)
            elif kind=='subscribe_ack' and trial and self._same_topic(trial['start'],row):
                if not trial['connected_during']:
                    self.add('subscribe_ack',elapsed-trial['start']['elapsed'],b)
                else:
                    self.issues['subscribe_ack:contains_connect_excluded']+=1
            elif kind=='topic_rejected' and trial and self._same_topic(trial['start'],row):
                trial['rejected']=row
            elif kind=='unsubscribe_ack' and trial and self._same_topic(trial['start'],row):
                if trial['rejected']:
                    self.add('unsubscribe_ack',elapsed-trial['rejected']['elapsed'],b)
                previous_unsub=row
                raw=[]
                decoded=None
            elif kind=='application_receive':
                raw.append(row)
                if (row.get('retained') is True and trial and self._same_topic(trial['start'],row)
                    and not trial['retained_seen']):
                    trial['retained_seen']=True
                    if not trial['connected_during']:
                        self.add('retained_delivery',elapsed-trial['start']['elapsed'],b)
                    else:
                        self.issues['retained_delivery:contains_connect_excluded']+=1
            elif kind=='candidate_seen':
                if len(raw)==1 and self._same_topic(raw[0],row):
                    decoded={'rx':raw[0],'check':row,'accepted':False}
                    checks.append(decoded)
                else:
                    decoded=None
                    self.issues['message_check:ambiguous_callback_pair_excluded']+=1
                raw=[]
            elif kind=='welcome_accepted':
                seq=row.get('sequence')
                incoming[(publisher_id,seq)].append(row)
                age=row.get('welcome_age')
                if isinstance(age,(int,float)) and math.isfinite(age) and age>=0:
                    age_proxies[seq].append(row['at']-age)
                if (decoded and not decoded['accepted'] and decoded['check'].get('publisher_id')==row.get('publisher_id')
                    and decoded['rx'].get('broker')==b and not raw):
                    decoded['check_end']=row
                    decoded['accepted']=True
                    receptions.append({'rx':decoded['rx'],'publisher':row['publisher_id'],
                                       'broker':b,'sequence':seq})
                else:
                    self.issues['live_delivery:ambiguous_accepted_reception_excluded']+=1
                decoded=None
            elif kind=='relay_forward_started':
                job={'node':publisher_id,'start':row,'publication':None}
                jobs.append(job)
                pending_job[b]=job
            elif kind=='application_publish_attempt' and row.get('message_type')=='CMD':
                op={'start':row,'queued':False,'connected_during':False,'end':None}
                if b in pending_pub:
                    pending_pub[b]['ambiguous']=True
                    op['ambiguous']=True
                    self.issues['publish_ack:overlapping_operations_excluded']+=1
                pending_pub[b]=op
                publications[(publisher_id,b,row.get('sequence'))].append(op)
                job=pending_job.pop(b,None)
                if job:
                    job['publication']=op
            elif kind=='publish_queued' and b in pending_pub:
                op=pending_pub[b]
                if self._same_topic(op['start'],row):
                    op['queued']=True
            elif kind=='application_publish' and row.get('message_type')=='CMD':
                op=pending_pub.pop(b,None)
                if op and row.get('sequence')==op['start'].get('sequence') and not op.get('ambiguous'):
                    op['end']=row
                    if row.get('ok') is True and op['queued'] and not op['connected_during']:
                        self.add('publish_ack',elapsed-op['start']['elapsed'],b)
                    elif op['connected_during']:
                        self.issues['publish_ack:contains_connect_excluded']+=1
        for check in checks:
            end=check.get('check_end',check['check'])
            self.add('message_check',end['elapsed']-check['rx']['elapsed'],check['rx'].get('broker'))
            self.counts['message_check:full_accept' if check['accepted'] else 'message_check:decode_proxy']+=1

    @staticmethod
    def _same_topic(a,b):
        return a.get('broker')==b.get('broker') and a.get('topic')==b.get('topic')

    def finish(self):
        missing=sorted(set(DELAYS)-set(self.samples))
        # Only map brokers with measured successful connection and subscription
        # timings. Other endpoints are not silently represented as calibrated.
        labels=sorted(b for b,ds in self.by_broker.items() if 'connect' in ds and 'subscribe_ack' in ds)
        mapping={str(i):b for i,b in enumerate(labels)}
        def distribution(key,bank):
            return {'samples':bank.values,'provenance':'derived_legacy_application_boundary: '+BOUNDARIES[key]}
        notes=[
            'Application-level composite/proxy calibration, not packet-boundary measurements.',
            'No CONNECT is included in sampled subscription, publication or live-delivery durations.',
            'message_check ends at acceptance when available and at candidate_seen otherwise.',
            'forward_queue starts at application acceptance, used as the enqueue proxy.',
            'origin_build uses payload issued_at when available, otherwise a welcome_age-based timestamp proxy.',
            'Successful observable operations only; failure probabilities and broker availability are not fitted.',
            'Independent marginal resampling does not preserve temporal or cross-client correlation.',
            'Cross-process wall timestamps are assumed comparable on the same experiment host.',
        ]
        profile={'name':'Legacy prototype: derived application-level timing profile',
                 'status':'mixed' if not missing else 'partial','notes':notes,
                 'delays':{k:distribution(k,self.samples[k]) for k in DELAYS if k in self.samples},
                 'brokers':{i:{k:distribution(k,v) for k,v in self.by_broker[b].items()}
                            for i,b in mapping.items()},'broker_index_map':mapping}
        report={'runs':self.runs,'complete':not missing,'missing_delays':missing,
                'boundaries':BOUNDARIES,'assumptions':notes,'sampling_seed':self.seed,'sample_limit':self.limit,
                'sample_statistics':{k:v.summary() for k,v in self.samples.items()},
                'broker_index_map':mapping,
                'broker_statistics':{b:{k:v.summary() for k,v in ds.items()} for b,ds in self.by_broker.items()},
                'excluded_or_ambiguous':dict(self.issues),'derivation_counts':dict(self.counts),
                'configured_parameters':{k:sorted(v,key=str) for k,v in self.parameters.items()},
                'source_sha256_versions':{k:sorted(v) for k,v in self.source_versions.items()},
                'event_file_sha256':self.manifest}
        return report,profile


def calibrate_legacy(directory,limit_runs=None,sample_limit=2000,seed=73):
    directory=Path(directory)
    if (directory/'config.json').is_file():
        runs=[directory]
    else:
        runs=sorted(p for p in directory.iterdir() if p.is_dir() and (p/'config.json').is_file()
                    and (p/'controller.events.jsonl').is_file())
    if not runs:
        raise ValueError('No legacy run directories found')
    if limit_runs is not None and limit_runs<1:
        raise ValueError('limit_runs must be positive')
    selected=runs if limit_runs is None else runs[:limit_runs]
    calibration=LegacyCalibration(sample_limit,seed)
    for run in selected:
        calibration.process_run(run)
    report,profile=calibration.finish()
    report['not_used_runs']=[p.name for p in runs[len(selected):]]
    return report,profile
