"""Independent checks of exported CSV/JSON files; does not import the model."""
import argparse
from collections import Counter, defaultdict
import csv
import json
import math
from pathlib import Path
import statistics


def close(a,b):
    assert (a is None and b is None) or (a is not None and b is not None and math.isclose(a,b,rel_tol=1e-12,abs_tol=1e-12)), (a,b)


def check(directory):
    result=json.loads((directory/'result.json').read_text())
    with (directory/'clients.csv').open(newline='') as file: clients=list(csv.DictReader(file))
    with (directory/'timeline.csv').open(newline='') as file: timeline=list(csv.DictReader(file))
    assert len(clients)==result['config']['clients']
    by_id={r['client']:r for r in clients}
    assert len(by_id)==len(clients)
    valid_hops={}
    for row in clients:
        current=row['client']
        seen=set()
        hops=0
        while current!='origin':
            if current in seen or current not in by_id or not by_id[current]['publisher']:
                hops=None
                break
            seen.add(current)
            current=by_id[current]['publisher']
            hops+=1
        recorded=int(row['hops']) if row['hops'] else None
        assert recorded==hops,(directory,row['client'],recorded,hops)
        if hops is not None: valid_hops[row['client']]=hops
    assert len(valid_hops)==result['connected_clients']
    counts={str(i):Counter() for i in range(result['config']['brokers'])}
    served=defaultdict(set)
    for node in valid_hops:
        row=by_id[node]
        counts[row['broker']][row['publisher']]+=1
        served[row['publisher']].add(row['broker'])
    assert result['publisher_subscribers_per_broker']=={b:dict(c) for b,c in counts.items()}
    assert result['publisher_counts_per_broker']=={b:len(c) for b,c in counts.items()}
    assert result['distinct_active_publishers']==len(served)
    assert result['active_publisher_broker_pairs']==sum(len(bs) for bs in served.values())
    assert result['c2_origin_brokers_served']==len(served.get('origin',set()))
    relay_counts=[len(v) for k,v in served.items() if k!='origin']
    close(result['c1_active_relays_brokers_served']['mean'],statistics.mean(relay_counts) if relay_counts else None)
    close(result['c4_hops_per_connected_client']['mean'],statistics.mean(valid_hops.values()) if valid_hops else None)
    rejections=[int(c['publisher_rejections']) for c in clients]
    close(result['c3_publisher_rejections_per_client']['mean'],statistics.mean(rejections))
    assert sum(h==1 for h in valid_hops.values())==result['direct_clients']
    assert sum(h>1 for h in valid_hops.values())==result['indirect_clients']
    assert all(float(a['time'])<=float(b['time']) for a,b in zip(timeline,timeline[1:]))
    if result['outcome']=='converged':
        assert len(valid_hops)==len(clients)
        assert not result['cycle_nodes']
        assert result['convergence_time']==float(timeline[-1]['time'])
        assert float(timeline[-1]['stable_for'])>=result['config']['stability_window']
        assert result['convergence_time']<=result['config']['max_time']
        for row in clients:
            if 'last_issued_at' in row:
                assert row['phase']=='selected'
                settled = row.get('leaf_settled', '').lower() in ('true', '1')
                if settled:
                    assert row['relay'].lower() not in ('true', '1')
                    close(float(row['leaf_settled_at']), float(row['first_valid_at']))
                else:
                    assert result['virtual_time']-float(row['last_issued_at'])<=result['config']['publisher_timeout']
    return {'run':directory.name,'clients':len(clients),'outcome':result['outcome'],
            'max_publishers_per_broker':max(len(c) for c in counts.values()),
            'timing_status':result['timing_profile']['status']}


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('directory')
    parser.add_argument('--report')
    args=parser.parse_args()
    directory=Path(args.directory)
    paths=[directory] if (directory/'result.json').exists() else sorted(directory.glob('run-*'))
    if not paths: parser.error('No simulation results found')
    runs=[check(p) for p in paths]
    report={'runs_checked':len(runs),'all_checks_passed':True,'runs':runs}
    if args.report: Path(args.report).write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps({'runs_checked':len(runs),'all_checks_passed':True,
                      'max_publishers_per_broker':max(r['max_publishers_per_broker'] for r in runs)}))


if __name__=='__main__':
    main()
