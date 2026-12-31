"""Verify pg_textsearch keyword recall on a disposable PostgreSQL database.

This is the pg_textsearch counterpart of test_paradedb_upgrade.py; it does not
reuse that script because its assertions depend on pg_search's ||| operator,
paradedb.score() and "Custom Scan" plan nodes.

Prerequisites: a PG17/18 database with pg_textsearch preloaded,
public.weknora_bm25 created and embeddings_search_idx built (see
website-docs/06-development/07-pg-textsearch-setup.md). Fixture rows are added
and removed inside one transaction, so the database is left untouched.

Run with a local psql client:
    python3 scripts/test_pg_textsearch_recall.py \
        --dsn 'postgres://postgres:pw@127.0.0.1:5432/disposable?sslmode=disable'
Or against a container (uses psql inside the container, like the Docker tests):
    python3 scripts/test_pg_textsearch_recall.py --container wk-pgts131-test --db wk_dp_go
"""
import argparse
import pathlib
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
INDEX = 'embeddings_search_idx'
CONFIG = 'public.weknora_bm25'
FIXTURE = [
    ('alpha-only', 'alpha alpha guide'),
    ('beta-only', 'beta notes'),
    ('both', 'alpha beta alpha beta'),
    ('none', 'zeta completely unrelated'),
    ('cn', '云数据库全文检索'),
]


def quote(s):
    return "'" + s.replace("'", "''") + "'"


class DB:
    def __init__(self, dsn=None, container=None, db='postgres'):
        self.dsn, self.container, self.db = dsn, container, db

    def sql(self, query):
        if self.container:
            cmd = ['docker', 'exec', '-i', self.container, 'psql', '-X', '-qAt',
                   '-U', 'postgres', '-d', self.db, '-v', 'ON_ERROR_STOP=1']
        else:
            cmd = ['psql', '-X', '-qAt', '-v', 'ON_ERROR_STOP=1', '-d', self.dsn]
        p = subprocess.run(cmd, input=query, text=True, capture_output=True)
        if p.returncode:
            raise RuntimeError(p.stderr.strip() or p.stdout.strip())
        return p.stdout.strip()


def fail(msg):
    print('FAIL: ' + msg)
    raise SystemExit(1)


def check(name, ok, detail=''):
    if not ok:
        fail(f'{name} {detail}')
    print(f'PASS: {name}')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--dsn', help='libpq DSN of a disposable pg_textsearch database')
    ap.add_argument('--container', help='container name to run psql inside')
    ap.add_argument('--db', default='postgres', help='database name when --container is used')
    args = ap.parse_args()
    if not args.dsn and not args.container:
        ap.error('provide --dsn or --container')
    db = DB(args.dsn, args.container, args.db)

    installed = db.sql("SELECT 1 FROM pg_extension WHERE extname='pg_textsearch'")
    check('pg_textsearch installed', installed == '1')
    indexdef = db.sql(f"SELECT indexdef FROM pg_indexes WHERE indexname='{INDEX}'")
    check('BM25 index uses frozen config name', 'text_config' in indexdef and CONFIG in indexdef, indexdef)

    # Two <@> occurrences only (SELECT + ORDER BY), ASC on the un-negated
    # expression. A third occurrence degrades to an outer Sort (design §13.5).
    plan_sql = ("EXPLAIN (COSTS OFF) SELECT id, -(content <@> to_bm25query('alpha beta', "
                f"'{INDEX}')) AS score FROM embeddings "
                f"ORDER BY content <@> to_bm25query('alpha beta', '{INDEX}') LIMIT 100")
    plan = db.sql('SET enable_seqscan = off; ' + plan_sql)
    check('ordered BM25 index scan', 'Index Scan' in plan and 'Order By' in plan, plan)
    check('no outer Sort', 'Sort' not in plan, plan)

    rows = '\n'.join(
        "INSERT INTO embeddings (source_id, source_type, chunk_id, knowledge_base_id, "
        f"content, dimension, is_enabled) VALUES ({quote(src)}, 0, {quote(src)}, 'recall-test', "
        f"{quote(content)}, 1024, true);"
        for src, content in FIXTURE)
    scored = ("SELECT source_id, -(content <@> to_bm25query('alpha beta', "
              f"'{INDEX}')) AS score FROM embeddings "
              f"ORDER BY content <@> to_bm25query('alpha beta', '{INDEX}') LIMIT 100")
    script = '\n'.join([
        'BEGIN;',
        rows,
        "SELECT count(*) FROM (" + scored + ') t WHERE t.score > 0;',
        "SELECT count(*) FROM (" + scored + ') t WHERE t.score = 0;',
        # The Chinese row must be the top hit with a positive score; counting
        # rows alone passes even when the config cannot segment Chinese.
        "SELECT coalesce((SELECT source_id FROM (SELECT source_id, -(content <@> "
        f"to_bm25query('云数据库', '{INDEX}')) AS score FROM embeddings "
        f"ORDER BY content <@> to_bm25query('云数据库', '{INDEX}') LIMIT 1) t "
        "WHERE t.score > 0), '<none>');",
        'ROLLBACK;',
    ])
    out = db.sql(script).splitlines()
    hits, zeros, cn_top = int(out[0]), int(out[1]), out[2]
    check('OR recall (alpha-only + beta-only + both)', hits == 3, f'hits={hits}')
    check('no zero-score rows under ordered scan', zeros == 0, f'zeros={zeros}')
    check('Chinese query ranks the Chinese row first', cn_top == 'cn',
          f'top={cn_top} (is public.weknora_bm25 based on a Chinese parser such as jiebacfg?)')

    # Language adaptation is DB-side only (ALTER MAPPING + REINDEX CONCURRENTLY);
    # the setup/troubleshooting docs cover that workflow, this script only checks
    # that the deployed dialect and index are the ones the Go code expects.
    print(f'OK: pg_textsearch recall checks passed on {INDEX}')


if __name__ == '__main__':
    try:
        main()
    except (RuntimeError, ValueError) as exc:
        print('FAIL: ' + str(exc))
        sys.exit(1)
