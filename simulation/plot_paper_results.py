"""Regenerate paper-style figures from a completed offline campaign."""
import argparse
import csv
import hashlib
import json
import math
import os
from pathlib import Path
import tempfile


def load_results(directory, allow_incomplete=False):
    report = json.loads((directory / 'campaign.json').read_text())
    with (directory / 'aggregated.csv').open(newline='') as stream:
        rows = list(csv.DictReader(stream))
    usable = (report['complete'] and report['not_converged'] == 0
              and all(int(r['runs_completed']) == int(r['runs_planned']) for r in rows))
    if not usable and not allow_incomplete:
        raise ValueError('Campaign incomplete or contains nonconverged runs; use --allow-incomplete only for an explicitly marked preview')
    if not rows:
        raise ValueError('No completed configurations to plot')
    return rows, usable


def draw(directory, destination=None, allow_incomplete=False):
    rows, complete = load_results(directory, allow_incomplete)
    os.environ.setdefault('MPLCONFIGDIR', str(Path(tempfile.gettempdir()) / 'mqtt-paper-matplotlib'))
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    import numpy as np
    plt.rcParams.update({'font.family':'serif','font.size':9,'pdf.fonttype':42,
                         'axes.spines.top':False,'axes.spines.right':False})
    out = destination or directory / 'figures'
    out.mkdir(parents=True, exist_ok=True)
    relays = sorted({float(r['relay_percent']) for r in rows})
    brokers = sorted({float(r['broker_percent']) for r in rows})
    exports = {}

    def value(row, key):
        text = row.get(key)
        return float(text) if text else math.nan

    def surface(metric, label, filename):
        z = np.full((len(brokers),len(relays)),np.nan)
        for row in rows:
            z[brokers.index(float(row['broker_percent'])),relays.index(float(row['relay_percent']))] = value(row, metric+'_mean')
        x,y = np.meshgrid(relays,brokers)
        fig = plt.figure(figsize=(4.6,3.6))
        ax = fig.add_subplot(111,projection='3d')
        if len(relays)>1 and len(brokers)>1:
            ax.plot_surface(x,y,z,cmap='viridis',linewidth=.2,edgecolor='white',alpha=.95)
        else:
            ax.scatter(x.ravel(),y.ravel(),z.ravel(),color='#167D73')
        # Figure-level labels avoid Matplotlib's clipped 3D text extents in PDF exports.
        fig.text(.73,.055,'Relay bots (%)',ha='center')
        fig.text(.28,.055,'Selected brokers (%)',ha='center')
        fig.text(.025,.55,label,rotation=90,ha='center',va='center')
        ax.view_init(elev=24,azim=-135)
        fig.subplots_adjust(left=.16,right=.94,bottom=.18,top=.98)
        fig.savefig(out/filename,bbox_inches='tight')
        plt.close(fig)
        exports[filename]={'metric':metric,'scope':'mean over converged runs'}

    surface('c1','Brokers per active relay','average_connections_of_relay.pdf')
    surface('c2','Brokers served by C&C','average_connections_of_cc.pdf')
    surface('r1_full_candidates','Candidate relays per broker','r1_full_candidates.pdf')
    surface('r2_greedy','Cooperating brokers (greedy)','r2_greedy_brokers.pdf')
    surface('r3_random','Cooperating brokers (random)','r3_random_brokers.pdf')
    surface('convergence_time','Time to confirmed regime (s)','convergence_time.pdf')

    selected = sorted([r for r in rows if float(r['broker_percent']) == max(brokers)],
                      key=lambda r:float(r['relay_percent']))
    x = [float(r['relay_percent']) for r in selected]

    def line(metrics, filename):
        fig,ax = plt.subplots(figsize=(4.2,3))
        for metric,label,color in metrics:
            means = [value(r,metric+'_mean') for r in selected]
            std = [value(r,metric+'_std') for r in selected]
            std = [0 if math.isnan(s) else s for s in std]
            ax.errorbar(x,means,yerr=std,fmt='o-',markersize=3,capsize=3,
                        linewidth=1.2,color=color,label=label)
        ax.set_xlabel('Relay bots (%)')
        if len(metrics)==1:ax.set_ylabel(metrics[0][1])
        else:ax.set_ylabel('Physical brokers served');ax.legend(frameon=False)
        ax.grid(alpha=.25)
        fig.tight_layout()
        fig.savefig(out/filename,bbox_inches='tight')
        plt.close(fig)
        exports[filename]={'metrics':[m[0] for m in metrics],
                          'selected_broker_percent':max(brokers),
                          'error_bars':'sample SD of per-run means, not within-run variation'}

    line([('c1','Active relay','#167D73'),('c2','C&C','#5B4C91')],'comparing_served_brokers.pdf')
    line([('c3','Distinct rejected publishers per client','#376FA1')],'discarded_publishers_vs_prob_relay.pdf')
    line([('c4','Mean MQTT hops per client','#167D73')],'mean_hops_to_CC_vs_prob_relay.pdf')
    manifest = {'complete_converged_campaign':complete,'preview':not complete,
        'data_sha256':hashlib.sha256((directory/'aggregated.csv').read_bytes()).hexdigest(),
        'plot_script_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        'metric_notes':{'c3':'Distinct publishers rejected per client',
            'r1':'Full configured relay candidate sets; no discard pruning',
            'r2':'Greedy upper bound on the minimum, not an exact minimum',
            'r3':'One seeded random broker order per run',
            'timing':'All empirical timing samples from the calibrated overlay'},
        'figures':exports}
    (out/'figure_manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
    print(json.dumps({'figures':len(exports),'output':str(out),'preview':not complete}))
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory',type=Path)
    parser.add_argument('--output',type=Path)
    parser.add_argument('--allow-incomplete',action='store_true')
    args = parser.parse_args()
    try:
        draw(args.directory,args.output,args.allow_incomplete)
    except (OSError,ValueError,ImportError) as error:
        parser.exit(2,f'error: {error}\n')


if __name__=='__main__':
    main()
