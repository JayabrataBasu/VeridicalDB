"""Uses a server through pandas and Alembic: pandas_alembic.py PORT."""
import sys, pandas as pd, sqlalchemy as sa, datetime
e = sa.create_engine(f'postgresql+psycopg://admin:adminpw@127.0.0.1:{sys.argv[1]}/db_pandas')
failed = 0

def t(n, f):
    global failed
    try:
        f()
    except Exception as x:
        failed += 1
        print('  pandas:', n, type(x).__name__, str(x)[:400].replace('\n', ' '))
df = pd.DataFrame({'a': [1, 2, 3], 'b': [1.5, None, 2], 'c': ['x', 'y', None], 'd': pd.to_datetime(['2026-01-02', '2026-01-03', '2026-01-04']), 'e': [True, False, True]})
t('to_sql', lambda: df.to_sql('pdt', e))
t('replace', lambda: df.to_sql('pdt', e, if_exists='replace', index=False))
t('multi', lambda: df.to_sql('pdt', e, if_exists='append', index=False, method='multi'))

def f():
    r = pd.read_sql('SELECT * FROM pdt WHERE a > 1', e)
    assert len(r) == 4 and str(r.d.dtype).startswith('datetime64'), r.dtypes
t('read_sql', f)
t('read_table', lambda: pd.read_sql_table('pdt', e))

def f():
    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    from alembic.autogenerate import compare_metadata
    m = sa.MetaData()
    p = sa.Table('ap', m, sa.Column('id', sa.Integer, primary_key=True), sa.Column('n', sa.String(20), nullable=False, index=True))
    sa.Table('ac', m, sa.Column('id', sa.BigInteger, primary_key=True), sa.Column('p', sa.ForeignKey('ap.id')), sa.Column('t', sa.DateTime(timezone=True), server_default=sa.func.now()), sa.UniqueConstraint('p', 't', name='uq'))
    with e.begin() as c:
        c.execute(sa.text('DROP TABLE pdt'))
        m.create_all(c)
        ctx = MigrationContext.configure(c, opts={'compare_type': True})
        d = compare_metadata(ctx, m)
        assert d == [], d
        op = Operations(ctx)
        op.add_column('ap', sa.Column('z', sa.Integer, server_default='3'))
        op.alter_column('ap', 'n', new_column_name='nn')
        op.alter_column('ap', 'nn', type_=sa.String(50))
        op.alter_column('ap', 'nn', nullable=True)
        op.create_index('iz', 'ap', ['z'])
        op.drop_index('iz')
        op.drop_column('ap', 'z')
        op.create_check_constraint('ck', 'ap', 'id > 0')
        op.drop_constraint('ck', 'ap')
        op.rename_table('ap', 'ap2')
t('alembic', f)
print('pandas/alembic:', failed, 'failed')
sys.exit(failed > 0)
