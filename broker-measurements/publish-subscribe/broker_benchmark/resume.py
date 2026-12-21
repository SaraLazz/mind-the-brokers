"""Resume a campaign at broker boundaries, keeping each segment independent."""
from dataclasses import asdict
import json
from pathlib import Path

from .engine import Settings, SUBSCRIBER_CONNECTION_MODE


FINAL_OUTCOMES = {'completed', 'connection_aborted', 'timeout', 'setup_failed'}


def prepare_resume(args, explicit):
    config_path = args.resume.resolve()
    if config_path.is_dir():
        config_path /= 'config.json'
    config = json.loads(config_path.read_text(encoding='utf-8'))
    if (config.get('schema_version') != 3 or config.get('mode') == 'retained_check'
            or not isinstance(config.get('brokers'), list)):
        raise ValueError('--resume requires a schema_version 3 benchmark campaign, not a retained check')
    if config.get('subscriber_connection_mode') != SUBSCRIBER_CONNECTION_MODE:
        raise ValueError('Cannot resume a previous reconnect-per-trial campaign with the persistent-subscriber '
                         'protocol. Start a new campaign; existing retained checks remain supported.')
    root = config_path.parent.parent
    run_id = config.get('run_id')
    if run_id != config_path.parent.name:
        raise ValueError('The source campaign directory must retain its original run ID')
    chain = [*config.get('resume_chain', []), run_id]
    if len(chain) != len(set(chain)) or any(Path(name).name != name or name in {'.', '..'} for name in chain):
        raise ValueError('Invalid or cyclic resume chain')
    for name, default in asdict(Settings()).items():
        value = config['settings'].get(name, default)
        option = '--' + name.replace('_', '-')
        if option in explicit and getattr(args, name) != value:
            raise ValueError(f'{option} must match the source campaign when resuming')
        setattr(args, name, value)
    for name in ['broker_workers', 'connection_threads']:
        if '--'+name.replace('_', '-') not in explicit:
            setattr(args, name, config.get(name, getattr(args, name)))
    for name in ['output', 'runtime_root']:
        if '--'+name.replace('_', '-') not in explicit:
            setattr(args, name, root)
        elif getattr(args, name).resolve() != root:
            raise ValueError('A resume must keep output and runtime-root beside its source campaign')
    if '--broker-limit' in explicit:
        raise ValueError('--resume already selects all unfinished brokers; do not add --broker-limit')
    campaign = [tuple(endpoint) for endpoint in config.get('campaign_brokers', config['brokers'])]
    if not campaign or len(set(campaign)) != len(campaign):
        raise ValueError('Invalid source campaign endpoints')
    finalized, unreadable = set(), 0
    for source in chain:
        folder = root / source
        source_config = json.loads((folder/'config.json').read_text(encoding='utf-8'))
        if (source_config.get('run_id') != source or source_config.get('settings') != config['settings']
                or source_config.get('subscriber_connection_mode') != SUBSCRIBER_CONNECTION_MODE):
            raise ValueError('Resume segments must retain their original configurations and workload')
        endpoints = source_config['brokers']
        for summary in folder.glob('broker-*/summary.json'):
            try:
                result = json.loads(summary.read_text(encoding='utf-8'))
                index = int(summary.parent.name.split('-')[-1])-1
                if not 0 <= index < len(endpoints):
                    raise ValueError('Invalid broker directory index')
                host, port = endpoints[index]
                if (result.get('endpoint') != f'{host}:{port}' or
                        result.get('subscriber_connection_mode') != SUBSCRIBER_CONNECTION_MODE or
                        result.get('settings') != source_config['settings'] or
                        not isinstance(result.get('cycle_counts'), dict) or 'passed' not in result):
                    raise ValueError('Incomplete or inconsistent broker result')
                if result.get('outcome') in FINAL_OUTCOMES:
                    finalized.add(tuple(endpoints[index]))
            except (ValueError, OSError, TypeError):
                unreadable += 1
    if not finalized <= set(campaign):
        raise ValueError('Resume reports contain endpoints outside the source campaign')
    args.endpoints = [endpoint for endpoint in campaign if endpoint not in finalized]
    args.resume_info = dict(resumed_from=run_id, resume_chain=chain,
                            campaign_brokers=campaign, campaign_total_brokers=len(campaign),
                            previously_finalized_brokers=len(finalized),
                            unreadable_previous_reports=unreadable)

