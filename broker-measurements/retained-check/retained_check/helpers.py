import csv
import hashlib
import sys


def write_csv(path, rows):
    if not rows:
        Path(path).write_text('')
        return
    columns = list(dict.fromkeys(key for row in rows for key in row))
    with Path(path).open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def topic_prefix(namespace):
    return 'mb/' + hashlib.sha256(namespace.encode()).hexdigest()[:32] + '/'


def check_capacity(sockets):
    if sys.platform == 'win32':
        if sockets > 480:
            raise ValueError('This parallelism exceeds the Windows selector capacity. Use the Linux Docker container.')
    else:
        import resource
        soft, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
        if soft != resource.RLIM_INFINITY and soft < sockets + 128:
            raise ValueError(f'Open-file limit {soft} is too low: allow at least {sockets + 128}; '
                             'the Docker Compose file configures 65536.')
